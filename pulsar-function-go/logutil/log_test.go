//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//

package logutil

import (
	"bytes"
	"io"
	"sync"
	"testing"

	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
)

// resetCapture puts the capture state and buffer back to the default before a test, and restores
// them afterwards so the package-level state does not leak between tests.
func resetCapture(t *testing.T) {
	t.Helper()
	SetCaptureEntries(true)
	DrainEntries()
	t.Cleanup(func() {
		SetCaptureEntries(true)
		DrainEntries()
	})
}

func TestCaptureEntriesToggle(t *testing.T) {
	resetCapture(t)

	Info("captured while enabled")
	entries := DrainEntries()
	if assert.Len(t, entries, 1) {
		assert.Contains(t, entries[0], "captured while enabled")
	}

	Info("captured before disable")
	SetCaptureEntries(false)
	entries = DrainEntries()
	if assert.Len(t, entries, 1) {
		assert.Contains(t, entries[0], "captured before disable")
	}

	Info("not captured while disabled")
	assert.Empty(t, DrainEntries())

	SetCaptureEntries(true)
	Info("captured again after re-enabling")
	entries = DrainEntries()
	if assert.Len(t, entries, 1) {
		assert.Contains(t, entries[0], "captured again after re-enabling")
	}
}

// TestDisabledCaptureStillWritesFormattedOutput checks that turning capture off only stops the
// buffering: the hook still adds the caller file:line and the entry is still written to the output.
func TestDisabledCaptureStillWritesFormattedOutput(t *testing.T) {
	resetCapture(t)
	SetCaptureEntries(false)

	var buf bytes.Buffer
	original := log.StandardLogger().Out
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(original) })

	Info("hello while capture is disabled")

	out := buf.String()
	assert.Contains(t, out, "hello while capture is disabled")
	// The contextHook runs before the capture check and records the calling file and line, which
	// the TextFormatter renders as "file:line:".
	assert.Regexp(t, `log_test\.go:\d+:`, out)
	assert.Empty(t, DrainEntries())
}

// TestCaptureEntriesConcurrentDisableAndDrain exercises concurrent logging, toggling, and
// draining under -race, and verifies no in-flight append leaks past disable+drain.
func TestCaptureEntriesConcurrentDisableAndDrain(t *testing.T) {
	resetCapture(t)

	original := log.StandardLogger().Out
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(original) })

	// Concurrent logging, toggling, and draining.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				Info("concurrent entry")
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			SetCaptureEntries(j%2 == 0)
		}
	}()
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			DrainEntries()
		}
	}()
	wg.Wait()

	// Disable and drain while writers are actively logging: once disable+drain completes,
	// no in-flight append may land in the buffer afterwards.
	SetCaptureEntries(true)
	DrainEntries()

	started := make(chan struct{})
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for i := 0; i < 4; i++ {
		writers.Add(1)
		go func(id int) {
			defer writers.Done()
			if id == 0 {
				close(started)
			}
			for {
				select {
				case <-stop:
					return
				default:
					Info("in-flight entry")
				}
			}
		}(i)
	}
	<-started
	SetCaptureEntries(false)
	DrainEntries()
	close(stop)
	writers.Wait()

	assert.Empty(t, DrainEntries())
}
