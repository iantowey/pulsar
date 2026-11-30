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
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/assert"
)

// recordingConsumer records the ack/nack calls. It embeds pulsar.Consumer so it satisfies the
// whole interface; the methods the ack path never calls are never invoked.
type recordingConsumer struct {
	pulsar.Consumer
	acked  []pulsar.Message
	nacked []pulsar.Message
}

func (c *recordingConsumer) Ack(msg pulsar.Message) error {
	c.acked = append(c.acked, msg)
	return nil
}

func (c *recordingConsumer) Nack(msg pulsar.Message) {
	c.nacked = append(c.nacked, msg)
}

// testMessage is a minimal pulsar.Message with a settable topic. The embedded interface is nil;
// only Topic and ID are needed by the ack path.
type testMessage struct {
	pulsar.Message
	topic string
	id    pulsar.MessageID
}

func (m *testMessage) Topic() string        { return m.topic }
func (m *testMessage) ID() pulsar.MessageID { return m.id }

// TestRespondMessageUsesMessageConsumer checks that a non-nil Consumer on the ConsumerMessage is
// preferred over the topic-map lookup.
func TestRespondMessageUsesMessageConsumer(t *testing.T) {
	msg := &testMessage{topic: "persistent://public/default/input", id: &MockMessageID{}}
	fromMessage := &recordingConsumer{}
	fromTopicMap := &recordingConsumer{}

	instance := &goInstance{consumers: map[string]pulsar.Consumer{
		"persistent://public/default/input": fromTopicMap,
	}}
	cm := pulsar.ConsumerMessage{Consumer: fromMessage, Message: msg}

	instance.ackInputMessage(cm)
	assert.Equal(t, []pulsar.Message{msg}, fromMessage.acked)
	assert.Empty(t, fromTopicMap.acked)

	instance.nackInputMessage(cm)
	assert.Equal(t, []pulsar.Message{msg}, fromMessage.nacked)
	assert.Empty(t, fromTopicMap.nacked)
}

// TestRespondMessageFallsBackToTopicConsumer checks that a nil Consumer falls back to the consumer
// indexed by the message's topic, with the partition stripped.
func TestRespondMessageFallsBackToTopicConsumer(t *testing.T) {
	cases := []struct {
		name  string
		topic string
	}{
		{"plain topic", "persistent://public/default/input"},
		{"partitioned topic", "persistent://public/default/input-partition-0"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			consumer := &recordingConsumer{}
			instance := &goInstance{consumers: map[string]pulsar.Consumer{
				"persistent://public/default/input": consumer,
			}}
			msg := &testMessage{topic: testCase.topic, id: &MockMessageID{}}

			instance.ackInputMessage(pulsar.ConsumerMessage{Message: msg})
			assert.Equal(t, []pulsar.Message{msg}, consumer.acked)

			instance.nackInputMessage(pulsar.ConsumerMessage{Message: msg})
			assert.Equal(t, []pulsar.Message{msg}, consumer.nacked)
		})
	}
}

// TestRespondMessageInvalidTopicIsNoOp checks that an unparsable topic with a nil Consumer is a
// no-op rather than a panic.
func TestRespondMessageInvalidTopicIsNoOp(t *testing.T) {
	instance := &goInstance{consumers: map[string]pulsar.Consumer{}}
	msg := &testMessage{topic: "invalid://public/default/input", id: &MockMessageID{}}

	assert.NotPanics(t, func() {
		instance.ackInputMessage(pulsar.ConsumerMessage{Message: msg})
		instance.nackInputMessage(pulsar.ConsumerMessage{Message: msg})
	})
}
