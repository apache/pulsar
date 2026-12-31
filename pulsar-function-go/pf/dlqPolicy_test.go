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

	pb "github.com/apache/pulsar/pulsar-function-go/pb"
)

func TestResolveDLQPolicy(t *testing.T) {
	const topic = "persistent://public/default/in"
	tests := []struct {
		name         string
		retryDetails *pb.RetryDetails
		topic        string
		subscription string
		expected     *pulsar.DLQPolicy
	}{
		{
			name:  "no retry details",
			topic: topic,
		},
		{
			// newInstanceConf always sets RetryDetails, so an unconfigured function gets zero values.
			name:         "retries not configured",
			retryDetails: &pb.RetryDetails{},
			topic:        topic,
		},
		{
			name:         "configured dead letter topic",
			retryDetails: &pb.RetryDetails{MaxMessageRetries: 3, DeadLetterTopic: "persistent://public/default/dlq"},
			topic:        topic,
			subscription: "sub",
			expected:     &pulsar.DLQPolicy{MaxDeliveries: 4, DeadLetterTopic: "persistent://public/default/dlq"},
		},
		{
			name:         "default dead letter topic",
			retryDetails: &pb.RetryDetails{MaxMessageRetries: 3},
			topic:        topic,
			subscription: "sub",
			expected:     &pulsar.DLQPolicy{MaxDeliveries: 4, DeadLetterTopic: topic + "-sub-DLQ"},
		},
		{
			name:         "default dead letter topic with the default subscription is a valid topic name",
			retryDetails: &pb.RetryDetails{MaxMessageRetries: 1},
			topic:        topic,
			subscription: getDefaultSubscriptionName("tenant", "ns", "fn"),
			expected:     &pulsar.DLQPolicy{MaxDeliveries: 2, DeadLetterTopic: topic + "-tenant-ns-fn-DLQ"},
		},
		{
			name:         "partitions share the default dead letter topic",
			retryDetails: &pb.RetryDetails{MaxMessageRetries: 1},
			topic:        topic + "-partition-2",
			subscription: "sub",
			expected:     &pulsar.DLQPolicy{MaxDeliveries: 2, DeadLetterTopic: topic + "-sub-DLQ"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			topicName, err := ParseTopicName(test.topic)
			assert.NoError(t, err)
			policy, err := resolveDLQPolicy(test.retryDetails, topicName, false, test.subscription)
			assert.NoError(t, err)
			assert.Equal(t, test.expected, policy)
		})
	}
}

func TestResolveDLQPolicyWithTopicPattern(t *testing.T) {
	topicName, err := ParseTopicName("persistent://public/default/in-.*")
	assert.NoError(t, err)

	_, err = resolveDLQPolicy(&pb.RetryDetails{MaxMessageRetries: 3}, topicName, true, "sub")
	assert.Error(t, err)

	policy, err := resolveDLQPolicy(
		&pb.RetryDetails{MaxMessageRetries: 3, DeadLetterTopic: "dlq"}, topicName, true, "sub")
	assert.NoError(t, err)
	assert.Equal(t, &pulsar.DLQPolicy{MaxDeliveries: 4, DeadLetterTopic: "dlq"}, policy)
}

// capturingClient records the options that the instance subscribes with.
type capturingClient struct {
	pulsar.Client
	options []pulsar.ConsumerOptions
}

func (c *capturingClient) Subscribe(options pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	c.options = append(c.options, options)
	return nil, nil
}

func TestSetupConsumerAppliesDLQPolicy(t *testing.T) {
	receiverQueueSize := &pb.ConsumerSpec_ReceiverQueueSize{Value: 10}
	specs := map[string]*pb.ConsumerSpec{
		"topic":                 {},
		"topic with queue size": {ReceiverQueueSize: receiverQueueSize},
		"regex":                 {IsRegexPattern: true},
		"regex with queue size": {IsRegexPattern: true, ReceiverQueueSize: receiverQueueSize},
	}

	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			client := &capturingClient{}
			instance := newGoInstance()
			instance.client = client
			instance.context.instanceConf.funcDetails.Source = &pb.SourceSpec{
				InputSpecs: map[string]*pb.ConsumerSpec{"persistent://public/default/in": spec},
			}
			instance.context.instanceConf.funcDetails.RetryDetails = &pb.RetryDetails{
				MaxMessageRetries: 3,
				DeadLetterTopic:   "persistent://public/default/dlq",
			}

			_, err := instance.setupConsumer()

			assert.NoError(t, err)
			assert.Len(t, client.options, 1)
			assert.Equal(t, &pulsar.DLQPolicy{MaxDeliveries: 4, DeadLetterTopic: "persistent://public/default/dlq"},
				client.options[0].DLQ)
		})
	}
}
