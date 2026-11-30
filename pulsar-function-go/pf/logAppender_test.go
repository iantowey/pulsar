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

package pf

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/assert"

	log "github.com/apache/pulsar/pulsar-function-go/logutil"
	pb "github.com/apache/pulsar/pulsar-function-go/pb"
)

// logAppenderTestClient returns a recordingProducer from CreateProducer so setupLogHandler
// can be tested without a broker.
type logAppenderTestClient struct {
	pulsar.Client
	producer pulsar.Producer
}

func (c *logAppenderTestClient) CreateProducer(pulsar.ProducerOptions) (pulsar.Producer, error) {
	return c.producer, nil
}

func enableLogCapture(t *testing.T) {
	t.Helper()
	log.SetCaptureEntries(true)
	log.DrainEntries()
	t.Cleanup(func() {
		log.SetCaptureEntries(true)
		log.DrainEntries()
	})
}

// recordingProducer records the payloads sent to the log topic.
type recordingProducer struct {
	MockPulsarProducer
	mutex    sync.Mutex
	payloads []string
	closed   bool
}

func (p *recordingProducer) SendAsync(_ context.Context, msg *pulsar.ProducerMessage,
	_ func(pulsar.MessageID, *pulsar.ProducerMessage, error)) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.payloads = append(p.payloads, string(msg.Payload))
}

func (p *recordingProducer) Close() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.closed = true
}

func (p *recordingProducer) sent(text string) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	for _, payload := range p.payloads {
		if strings.Contains(payload, text) {
			return true
		}
	}
	return false
}

func TestLogAppenderFlushesPeriodically(t *testing.T) {
	enableLogCapture(t)
	producer := &recordingProducer{}
	appender := &LogAppender{producer: producer}
	appender.startFlushing(10 * time.Millisecond)
	defer appender.Stop()

	log.Info("logged while no message is processed")

	assert.Eventually(t, func() bool {
		return producer.sent("logged while no message is processed")
	}, 5*time.Second, 10*time.Millisecond)
}

func TestLogAppenderStopFlushesRemainingEntries(t *testing.T) {
	enableLogCapture(t)
	producer := &recordingProducer{}
	appender := &LogAppender{producer: producer}
	appender.startFlushing(time.Hour)

	log.Info("logged right before stopping")
	appender.Stop()

	assert.True(t, producer.sent("logged right before stopping"))
	assert.True(t, producer.closed)
	assert.Nil(t, appender.producer)
}

func TestAddLogTopicHandlerWithoutLogTopic(t *testing.T) {
	enableLogCapture(t)
	log.Info("logged before setup without a log topic")
	ctx := NewFuncContext()
	ctx.instanceConf.funcDetails.LogTopic = ""
	instance := &goInstance{context: ctx}
	assert.NoError(t, instance.setupLogHandler())

	log.Info("logged without a log topic")
	instance.addLogTopicHandler()

	assert.Empty(t, log.DrainEntries())
}

// TestSetupLogHandlerReenablesCaptureForLaterLogTopic checks that disabling capture for an
// instance without a log topic does not stick when a later setup configures a log topic.
func TestSetupLogHandlerReenablesCaptureForLaterLogTopic(t *testing.T) {
	enableLogCapture(t)

	log.Info("logged before no-topic setup")
	noTopicInstance := &goInstance{
		context: &FunctionContext{
			instanceConf: &instanceConf{
				funcDetails: pb.FunctionDetails{
					Tenant:    "public",
					Namespace: "default",
					Name:      "no-log-topic-fn",
				},
			},
		},
	}
	assert.NoError(t, noTopicInstance.setupLogHandler())
	assert.Empty(t, log.DrainEntries())

	log.Info("logged while capture disabled")
	assert.Empty(t, log.DrainEntries())

	producer := &recordingProducer{}
	withTopicInstance := &goInstance{
		client: &logAppenderTestClient{producer: producer},
		context: &FunctionContext{
			instanceConf: &instanceConf{
				funcDetails: pb.FunctionDetails{
					Tenant:    "public",
					Namespace: "default",
					Name:      "with-log-topic-fn",
					LogTopic:  "persistent://public/default/logs",
				},
			},
		},
	}
	assert.NoError(t, withTopicInstance.setupLogHandler())
	defer withTopicInstance.closeLogTopic()

	log.Info("logged after log-topic setup")
	withTopicInstance.addLogTopicHandler()

	assert.True(t, producer.sent("logged after log-topic setup"))
	assert.False(t, producer.sent("logged while capture disabled"))
}
