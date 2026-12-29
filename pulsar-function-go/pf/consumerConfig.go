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
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"

	log "github.com/apache/pulsar/pulsar-function-go/logutil"
	pb "github.com/apache/pulsar/pulsar-function-go/pb"
)

const defaultJavaCryptoKeyReaderClassName = "org.apache.pulsar.client.impl.DefaultCryptoKeyReader"

type cryptoKeyReaderConfig struct {
	DefaultPublicKey  string            `json:"defaultPublicKey"`
	DefaultPrivateKey string            `json:"defaultPrivateKey"`
	PublicKeyPath     string            `json:"publicKeyPath"`
	PrivateKeyPath    string            `json:"privateKeyPath"`
	PublicKeys        map[string]string `json:"publicKeys"`
	PrivateKeys       map[string]string `json:"privateKeys"`
}

// mapFileKeyReader implements crypto.KeyReader using per-key file paths with default fallbacks,
// supporting both Java's DefaultCryptoKeyReaderConfigurationData keys (defaultPublicKey /
// defaultPrivateKey / publicKeys / privateKeys) and Python's CryptoKeyReader keys (publicKeyPath /
// privateKeyPath).
type mapFileKeyReader struct {
	defaultPublicKey  string
	defaultPrivateKey string
	publicKeys        map[string]string
	privateKeys       map[string]string
}

func (r *mapFileKeyReader) PublicKey(keyName string, keyMeta map[string]string) (*crypto.EncryptionKeyInfo, error) {
	path := r.publicKeys[keyName]
	if path == "" {
		path = r.defaultPublicKey
	}
	return readKeyFile(keyName, path, keyMeta)
}

func (r *mapFileKeyReader) PrivateKey(keyName string, keyMeta map[string]string) (*crypto.EncryptionKeyInfo, error) {
	path := r.privateKeys[keyName]
	if path == "" {
		path = r.defaultPrivateKey
	}
	return readKeyFile(keyName, path, keyMeta)
}

func readKeyFile(keyName, rawPath string, keyMeta map[string]string) (*crypto.EncryptionKeyInfo, error) {
	if rawPath == "" {
		return nil, fmt.Errorf("no key path configured for key %q", keyName)
	}
	path := strings.TrimPrefix(rawPath, "file://")
	key, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return crypto.NewEncryptionKeyInfo(keyName, key, keyMeta), nil
}

// consumerOptionsFromSpec builds the pulsar.ConsumerOptions configured by an input ConsumerSpec
// on top of the instance-wide defaults in base (SubscriptionName, Properties, Type,
// MessageChannel, SubscriptionInitialPosition, NackRedeliveryDelay).
//
// Supported ConsumerSpec fields:
//   - IsRegexPattern / topic            -> TopicsPattern or Topic
//   - ConsumerProperties                -> matching pulsar.ConsumerOptions fields (consumerName,
//     priorityLevel, readCompacted, replicateSubscriptionState, receiverQueueSize,
//     maxPendingChunkedMessage, autoAckOldestChunkedMessageOnQueueFull, batchIndexAckEnabled);
//     unsupported keys are logged as warnings so Java-only options do not fail startup.
//   - ReceiverQueueSize                 -> ReceiverQueueSize (wins over consumerProperties)
//   - SchemaProperties                  -> Schema properties when SchemaType is empty/BYTES/STRING
//     or a numeric primitive; structured schemas needing a definition fail explicitly.
//   - CryptoSpec                        -> Decryption (*pulsar.MessageDecryptionInfo)
//   - PoolMessages / MessagePayloadProcessorSpec -> rejected explicitly at startup because
//     pulsar-client-go does not support message pooling or custom payload processors.
func consumerOptionsFromSpec(
	topic string,
	spec *pb.ConsumerSpec,
	base pulsar.ConsumerOptions,
) (pulsar.ConsumerOptions, error) {
	options := base
	if spec == nil {
		options.Topic = topic
		return options, nil
	}

	if spec.PoolMessages {
		return pulsar.ConsumerOptions{}, fmt.Errorf(
			"poolMessages for input topic %s is not supported by the Go function runtime", topic)
	}
	if spec.MessagePayloadProcessorSpec != nil {
		return pulsar.ConsumerOptions{}, fmt.Errorf(
			"messagePayloadProcessorSpec for input topic %s is not supported by the Go function runtime", topic)
	}

	if spec.IsRegexPattern {
		options.TopicsPattern = topic
	} else {
		options.Topic = topic
	}

	if err := applyConsumerProperties(topic, spec.ConsumerProperties, &options); err != nil {
		return pulsar.ConsumerOptions{}, err
	}

	// Explicit ConsumerSpec.ReceiverQueueSize takes precedence over consumerProperties,
	// matching PulsarSource.createConsumeBuilder in the Java runtime.
	if spec.ReceiverQueueSize != nil {
		options.ReceiverQueueSize = int(spec.ReceiverQueueSize.Value)
	}

	if len(spec.SchemaProperties) > 0 {
		schema, err := schemaWithProperties(topic, spec.SchemaType, spec.SchemaProperties)
		if err != nil {
			return pulsar.ConsumerOptions{}, err
		}
		options.Schema = schema
	}

	decryption, err := buildMessageDecryptionInfo(topic, spec.CryptoSpec)
	if err != nil {
		return pulsar.ConsumerOptions{}, err
	}
	options.Decryption = decryption

	return options, nil
}

func applyConsumerProperties(
	topic string,
	consumerProps map[string]string,
	options *pulsar.ConsumerOptions,
) error {
	if len(consumerProps) == 0 {
		return nil
	}

	keys := make([]string, 0, len(consumerProps))
	for k := range consumerProps {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, key := range keys {
		val := consumerProps[key]
		switch key {
		case "consumerName":
			options.Name = val
		case "priorityLevel":
			n, err := parseNonNegativeInt(key, val, topic)
			if err != nil {
				return err
			}
			options.PriorityLevel = n
		case "receiverQueueSize":
			n, err := parseNonNegativeInt(key, val, topic)
			if err != nil {
				return err
			}
			options.ReceiverQueueSize = n
		case "maxPendingChunkedMessage":
			n, err := parseNonNegativeInt(key, val, topic)
			if err != nil {
				return err
			}
			options.MaxPendingChunkedMessage = n
		case "readCompacted":
			b, err := parseBoolProperty(key, val, topic)
			if err != nil {
				return err
			}
			options.ReadCompacted = b
		case "replicateSubscriptionState":
			b, err := parseBoolProperty(key, val, topic)
			if err != nil {
				return err
			}
			options.ReplicateSubscriptionState = b
		case "autoAckOldestChunkedMessageOnQueueFull":
			b, err := parseBoolProperty(key, val, topic)
			if err != nil {
				return err
			}
			options.AutoAckIncompleteChunk = b
		case "batchIndexAckEnabled":
			b, err := parseBoolProperty(key, val, topic)
			if err != nil {
				return err
			}
			options.EnableBatchIndexAcknowledgment = b
		default:
			log.Warnf("consumerProperties key %q for input topic %s is not supported "+
				"by the Go function runtime and is ignored", key, topic)
		}
	}
	return nil
}

func parseNonNegativeInt(key, val, topic string) (int, error) {
	n, err := strconv.Atoi(val)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid %s=%q in consumerProperties for input topic %s", key, val, topic)
	}
	return n, nil
}

func parseBoolProperty(key, val, topic string) (bool, error) {
	b, err := strconv.ParseBool(val)
	if err != nil {
		return false, fmt.Errorf("invalid %s=%q in consumerProperties for input topic %s", key, val, topic)
	}
	return b, nil
}

func schemaWithProperties(
	topic string,
	schemaType string,
	schemaProps map[string]string,
) (pulsar.Schema, error) {
	props := maps.Clone(schemaProps)
	switch strings.ToUpper(schemaType) {
	case "", "BYTES":
		return pulsar.NewBytesSchema(props), nil
	case "STRING":
		return pulsar.NewStringSchema(props), nil
	case "INT8":
		return pulsar.NewInt8Schema(props), nil
	case "INT16":
		return pulsar.NewInt16Schema(props), nil
	case "INT32":
		return pulsar.NewInt32Schema(props), nil
	case "INT64":
		return pulsar.NewInt64Schema(props), nil
	case "FLOAT":
		return pulsar.NewFloatSchema(props), nil
	case "DOUBLE":
		return pulsar.NewDoubleSchema(props), nil
	default:
		return nil, fmt.Errorf(
			"schemaProperties for input topic %s is not supported with schemaType %q in the Go function runtime",
			topic, schemaType)
	}
}

func buildMessageDecryptionInfo(topic string, spec *pb.CryptoSpec) (*pulsar.MessageDecryptionInfo, error) {
	if spec == nil {
		return nil, nil
	}
	// Proto3 default empty message has no reader class, config, or non-default failure action.
	if spec.CryptoKeyReaderClassName == "" &&
		spec.CryptoKeyReaderConfig == "" &&
		spec.ConsumerCryptoFailureAction == pb.CryptoSpec_FAIL {
		return nil, nil
	}
	if spec.CryptoKeyReaderClassName != "" && spec.CryptoKeyReaderClassName != defaultJavaCryptoKeyReaderClassName {
		return nil, fmt.Errorf(
			"custom cryptoKeyReaderClassName %q for input topic %s is not supported by the Go function runtime",
			spec.CryptoKeyReaderClassName, topic)
	}
	if spec.CryptoKeyReaderConfig == "" {
		return nil, fmt.Errorf("cryptoSpec for input topic %s requires cryptoKeyReaderConfig", topic)
	}

	var cfg cryptoKeyReaderConfig
	if err := json.Unmarshal([]byte(spec.CryptoKeyReaderConfig), &cfg); err != nil {
		return nil, fmt.Errorf("invalid cryptoKeyReaderConfig for input topic %s: %w", topic, err)
	}

	defaultPub := cfg.DefaultPublicKey
	if defaultPub == "" {
		defaultPub = cfg.PublicKeyPath
	}
	defaultPriv := cfg.DefaultPrivateKey
	if defaultPriv == "" {
		defaultPriv = cfg.PrivateKeyPath
	}
	if defaultPub == "" && defaultPriv == "" && len(cfg.PublicKeys) == 0 && len(cfg.PrivateKeys) == 0 {
		return nil, fmt.Errorf("cryptoKeyReaderConfig for input topic %s defines no key paths", topic)
	}

	var failureAction int
	switch spec.ConsumerCryptoFailureAction {
	case pb.CryptoSpec_FAIL:
		failureAction = crypto.ConsumerCryptoFailureActionFail
	case pb.CryptoSpec_DISCARD:
		failureAction = crypto.ConsumerCryptoFailureActionDiscard
	case pb.CryptoSpec_CONSUME:
		failureAction = crypto.ConsumerCryptoFailureActionConsume
	default:
		return nil, fmt.Errorf(
			"unsupported consumerCryptoFailureAction %v for input topic %s",
			spec.ConsumerCryptoFailureAction, topic)
	}

	return &pulsar.MessageDecryptionInfo{
		KeyReader: &mapFileKeyReader{
			defaultPublicKey:  defaultPub,
			defaultPrivateKey: defaultPriv,
			publicKeys:        cfg.PublicKeys,
			privateKeys:       cfg.PrivateKeys,
		},
		ConsumerCryptoFailureAction: failureAction,
	}, nil
}
