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
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/apache/pulsar/pulsar-function-go/pb"
)

type recordingClient struct {
	pulsar.Client
	subscribed []pulsar.ConsumerOptions
}

func (c *recordingClient) Subscribe(options pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	c.subscribed = append(c.subscribed, options)
	return nil, nil
}

func newTestConsumerInstance(client pulsar.Client, inputSpecs map[string]*pb.ConsumerSpec) *goInstance {
	fc := &FunctionContext{
		instanceConf: &instanceConf{
			instanceID: 1,
			funcDetails: pb.FunctionDetails{
				Tenant:    "public",
				Namespace: "default",
				Name:      "test-fn",
				Source: &pb.SourceSpec{
					InputSpecs: inputSpecs,
				},
			},
		},
	}
	gi := &goInstance{
		client:    client,
		consumers: make(map[string]pulsar.Consumer),
		context:   fc,
	}
	gi.stats = NewStatWithLabelValues(gi.getMetricsLabels()...)
	return gi
}

func TestSetupConsumer_AppliesConsumerProperties(t *testing.T) {
	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			ConsumerProperties: map[string]string{
				"consumerName":                           "custom-consumer",
				"priorityLevel":                          "2",
				"readCompacted":                          "true",
				"replicateSubscriptionState":             "true",
				"receiverQueueSize":                      "250",
				"maxPendingChunkedMessage":               "50",
				"autoAckOldestChunkedMessageOnQueueFull": "true",
				"batchIndexAckEnabled":                   "true",
				"unknownCustomKey":                       "ignored",
			},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)

	opts := client.subscribed[0]
	assert.Equal(t, "custom-consumer", opts.Name)
	assert.Equal(t, 2, opts.PriorityLevel)
	assert.True(t, opts.ReadCompacted)
	assert.True(t, opts.ReplicateSubscriptionState)
	assert.Equal(t, 250, opts.ReceiverQueueSize)
	assert.Equal(t, 50, opts.MaxPendingChunkedMessage)
	assert.True(t, opts.AutoAckIncompleteChunk)
	assert.True(t, opts.EnableBatchIndexAcknowledgment)
	// Runtime subscription metadata properties must stay intact.
	assert.Equal(t, "pulsar-function", opts.Properties["application"])
	assert.Equal(t, "public/default/test-fn", opts.Properties["id"])
}

func TestSetupConsumer_ExplicitReceiverQueueSizeOverridesConsumerProperties(t *testing.T) {
	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			ReceiverQueueSize: &pb.ConsumerSpec_ReceiverQueueSize{Value: 500},
			ConsumerProperties: map[string]string{
				"receiverQueueSize": "250",
			},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)
	assert.Equal(t, 500, client.subscribed[0].ReceiverQueueSize)
}

func TestSetupConsumer_AppliesCryptoSpec(t *testing.T) {
	dir := t.TempDir()
	pubPath := filepath.Join(dir, "pub.pem")
	privPath := filepath.Join(dir, "priv.pem")
	require.NoError(t, os.WriteFile(pubPath, []byte("pub-key-data"), 0600))
	require.NoError(t, os.WriteFile(privPath, []byte("priv-key-data"), 0600))

	cfgJSON := `{"defaultPublicKey":` + `"` + filepath.ToSlash(pubPath) + `"` +
		`,"defaultPrivateKey":` + `"` + filepath.ToSlash(privPath) + `"}`

	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			IsRegexPattern: true,
			CryptoSpec: &pb.CryptoSpec{
				CryptoKeyReaderClassName:    "org.apache.pulsar.client.impl.DefaultCryptoKeyReader",
				CryptoKeyReaderConfig:       cfgJSON,
				ConsumerCryptoFailureAction: pb.CryptoSpec_DISCARD,
			},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)

	opts := client.subscribed[0]
	assert.Equal(t, "persistent://public/default/input", opts.TopicsPattern)
	require.NotNil(t, opts.Decryption)
	assert.Equal(t, crypto.ConsumerCryptoFailureActionDiscard, opts.Decryption.ConsumerCryptoFailureAction)
	require.NotNil(t, opts.Decryption.KeyReader)

	pubInfo, err := opts.Decryption.KeyReader.PublicKey("any", nil)
	require.NoError(t, err)
	assert.Equal(t, []byte("pub-key-data"), pubInfo.Key())

	privInfo, err := opts.Decryption.KeyReader.PrivateKey("any", nil)
	require.NoError(t, err)
	assert.Equal(t, []byte("priv-key-data"), privInfo.Key())
}

func TestSetupConsumer_AppliesSchemaProperties(t *testing.T) {
	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			SchemaType:       "STRING",
			SchemaProperties: map[string]string{"__alwaysAllowNull": "true"},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)
	require.NotNil(t, client.subscribed[0].Schema)

	info := client.subscribed[0].Schema.GetSchemaInfo()
	require.NotNil(t, info)
	assert.Equal(t, pulsar.STRING, info.Type)
	assert.Equal(t, map[string]string{"__alwaysAllowNull": "true"}, info.Properties)
}

func TestSetupConsumer_AppliesPerKeyCryptoMapAndFileScheme(t *testing.T) {
	dir := t.TempDir()
	pubPath := filepath.Join(dir, "k1-pub.pem")
	privPath := filepath.Join(dir, "k1-priv.pem")
	require.NoError(t, os.WriteFile(pubPath, []byte("k1-pub"), 0600))
	require.NoError(t, os.WriteFile(privPath, []byte("k1-priv"), 0600))

	cfgJSON := `{"publicKeys":{"k1":"file://` + filepath.ToSlash(pubPath) +
		`"},"privateKeys":{"k1":"file://` + filepath.ToSlash(privPath) + `"}}`

	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			CryptoSpec: &pb.CryptoSpec{
				CryptoKeyReaderConfig:       cfgJSON,
				ConsumerCryptoFailureAction: pb.CryptoSpec_CONSUME,
			},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)

	dec := client.subscribed[0].Decryption
	require.NotNil(t, dec)
	assert.Equal(t, crypto.ConsumerCryptoFailureActionConsume, dec.ConsumerCryptoFailureAction)

	pubInfo, err := dec.KeyReader.PublicKey("k1", nil)
	require.NoError(t, err)
	assert.Equal(t, []byte("k1-pub"), pubInfo.Key())

	privInfo, err := dec.KeyReader.PrivateKey("k1", nil)
	require.NoError(t, err)
	assert.Equal(t, []byte("k1-priv"), privInfo.Key())

	_, err = dec.KeyReader.PublicKey("missing", nil)
	assert.Error(t, err)
}

func TestSetupConsumer_EmptyCryptoSpecIsNoOp(t *testing.T) {
	client := &recordingClient{}
	gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
		"persistent://public/default/input": {
			CryptoSpec: &pb.CryptoSpec{},
		},
	})

	_, err := gi.setupConsumer()
	require.NoError(t, err)
	require.Len(t, client.subscribed, 1)
	assert.Nil(t, client.subscribed[0].Decryption)
}

func TestSetupConsumer_RejectsUnsupportedOptions(t *testing.T) {
	tests := []struct {
		name string
		spec *pb.ConsumerSpec
	}{
		{
			name: "poolMessages is unsupported",
			spec: &pb.ConsumerSpec{PoolMessages: true},
		},
		{
			name: "messagePayloadProcessorSpec is unsupported",
			spec: &pb.ConsumerSpec{
				MessagePayloadProcessorSpec: &pb.MessagePayloadProcessorSpec{
					ClassName: "com.example.Processor",
				},
			},
		},
		{
			name: "SEND failure action is invalid for consumer",
			spec: &pb.ConsumerSpec{
				CryptoSpec: &pb.CryptoSpec{
					CryptoKeyReaderConfig:       `{"publicKeyPath":"/tmp/pub.pem","privateKeyPath":"/tmp/priv.pem"}`,
					ConsumerCryptoFailureAction: pb.CryptoSpec_SEND,
				},
			},
		},
		{
			name: "custom cryptoKeyReaderClassName is unsupported",
			spec: &pb.ConsumerSpec{
				CryptoSpec: &pb.CryptoSpec{
					CryptoKeyReaderClassName: "com.example.CustomKeyReader",
				},
			},
		},
		{
			name: "invalid cryptoKeyReaderConfig JSON",
			spec: &pb.ConsumerSpec{
				CryptoSpec: &pb.CryptoSpec{
					CryptoKeyReaderConfig: "{not-json",
				},
			},
		},
		{
			name: "invalid priorityLevel in consumerProperties",
			spec: &pb.ConsumerSpec{
				ConsumerProperties: map[string]string{"priorityLevel": "-1"},
			},
		},
		{
			name: "invalid readCompacted in consumerProperties",
			spec: &pb.ConsumerSpec{
				ConsumerProperties: map[string]string{"readCompacted": "not-a-bool"},
			},
		},
		{
			name: "schemaProperties with AVRO schemaType is unsupported",
			spec: &pb.ConsumerSpec{
				SchemaType:       "AVRO",
				SchemaProperties: map[string]string{"k": "v"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &recordingClient{}
			gi := newTestConsumerInstance(client, map[string]*pb.ConsumerSpec{
				"persistent://public/default/input": tc.spec,
			})
			_, err := gi.setupConsumer()
			assert.Error(t, err)
			assert.Empty(t, client.subscribed)
		})
	}
}
