/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.client.impl;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.client.api.EncodeData.isValidSchemaId;
import static org.apache.pulsar.client.util.TypeCheckUtil.checkType;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaIdUtil;
import org.apache.pulsar.common.schema.SchemaType;

public class TypedMessageBuilderImpl<T> implements TypedMessageBuilder<T> {

    private static final long serialVersionUID = 0L;

    private static final ByteBuffer EMPTY_CONTENT = ByteBuffer.allocate(0);

    private final transient ProducerBase<?> producer;
    // Plain payloads need no builder metadata; emitted messages still own their metadata copy.
    private transient MessageMetadata msgMetadata;
    private final transient Schema<T> schema;
    private transient ByteBuffer content;
    private final transient TransactionImpl txn;
    private transient T value;
    private transient EncodeData encodedValue;
    private transient byte[] snapshotPayload;
    private transient boolean hasSeparatedKeyMetadata;

    public TypedMessageBuilderImpl(ProducerBase<?> producer, Schema<T> schema) {
        this(producer, schema, null);
    }

    public TypedMessageBuilderImpl(ProducerBase<?> producer,
                                   Schema<T> schema,
                                   TransactionImpl txn) {
        this.producer = producer;
        this.schema = schema;
        this.content = EMPTY_CONTENT;
        this.txn = txn;
    }

    /** Encode before deferring a send. A schema may return the caller's mutable byte array. */
    public void snapshotValue() {
        if (snapshotPayload != null) {
            return;
        }
        buildPayloadAndMetadata();
        byte[] payload = new byte[content.remaining()];
        content.duplicate().get(payload);
        snapshotPayload = payload;
        encodedValue = null;
        value = null;
    }

    private long beforeSend() {
        if (snapshotPayload != null) {
            // snapshotValue() already set the metadata for this payload.
            content = ByteBuffer.wrap(snapshotPayload);
        } else {
            buildPayloadAndMetadata();
        }

        if (txn == null) {
            return -1L;
        }
        getOrCreateMetadata().setTxnidLeastBits(txn.getTxnIdLeastBits());
        getOrCreateMetadata().setTxnidMostBits(txn.getTxnIdMostBits());
        return -1L;
    }

    @Override
    public MessageId send() throws PulsarClientException {
        try {
            // enqueue the message to the buffer
            CompletableFuture<MessageId> sendFuture = sendAsync();

            if (!sendFuture.isDone()) {
                // the send request wasn't completed yet (e.g. not failing at enqueuing), then attempt to triggerFlush
                // it out
                producer.triggerFlush();
            }

            return sendFuture.get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public CompletableFuture<MessageId> sendAsync() {
        Message<T> message = getMessage();
        CompletableFuture<MessageId> sendFuture;
        if (txn != null) {
            sendFuture = producer.internalSendWithTxnAsync(message, txn);
            txn.registerSendOp(sendFuture);
        } else {
            sendFuture = producer.internalSendAsync(message);
        }
        return sendFuture;
    }

    @Override
    public TypedMessageBuilder<T> key(String key) {
        checkKeyAllowed();
        return setPartitionKey(key, false);
    }

    @Override
    public TypedMessageBuilder<T> keyBytes(byte[] key) {
        checkKeyAllowed();
        return setPartitionKey(key == null ? null : Base64.getEncoder().encodeToString(key), true);
    }

    private void checkKeyAllowed() {
        getKeyValueSchema().ifPresent(keyValueSchema -> checkArgument(
                keyValueSchema.getKeyValueEncodingType() != KeyValueEncodingType.SEPARATED,
                "This method is not allowed to set keys when in encoding type is SEPARATED"));
    }

    private TypedMessageBuilder<T> setPartitionKey(String key, boolean base64Encoded) {
        MessageMetadata metadata = getOrCreateMetadata();
        if (key == null) {
            metadata.clearPartitionKey();
            metadata.clearPartitionKeyB64Encoded();
            metadata.setNullPartitionKey(true);
        } else {
            metadata.clearNullPartitionKey();
            metadata.setPartitionKey(key);
            metadata.setPartitionKeyB64Encoded(base64Encoded);
        }
        return this;
    }

    @Override
    public TypedMessageBuilder<T> orderingKey(byte[] orderingKey) {
        getOrCreateMetadata().setOrderingKey(orderingKey);
        return this;
    }

    @Override
    public TypedMessageBuilder<T> value(T value) {
        snapshotPayload = null;
        this.value = value;
        return this;
    }

    /**
     * Supply the value already encoded with this builder's schema, so that the message uses it as its
     * payload instead of encoding the value itself. Lets a caller encode on its own thread ahead of the
     * send: the V5 client encodes before a message enters its per-segment dispatch chain, so that it can
     * charge the client memory limit the exact payload size up front. Not for key/value schemas, whose
     * key half is carried separately from the payload.
     */
    public TypedMessageBuilderImpl<T> encodedValue(EncodeData encodedValue) {
        checkArgument(getKeyValueSchema().isEmpty(), "encodedValue is not supported for key/value schemas");
        snapshotPayload = null;
        this.encodedValue = encodedValue;
        return this;
    }

    @Override
    public TypedMessageBuilder<T> property(String name, String value) {
        checkArgument(name != null, "Need Non-Null name");
        checkArgument(value != null, "Need Non-Null value for name: " + name);
        getOrCreateMetadata().addProperty()
                    .setKey(name)
                    .setValue(value);
        return this;
    }

    @Override
    public TypedMessageBuilder<T> properties(Map<String, String> properties) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            checkArgument(entry.getKey() != null, "Need Non-Null key");
            checkArgument(entry.getValue() != null, "Need Non-Null value for key: " + entry.getKey());
            getOrCreateMetadata().addProperty()
                    .setKey(entry.getKey())
                    .setValue(entry.getValue());
        }

        return this;
    }

    @Override
    public TypedMessageBuilder<T> eventTime(long timestamp) {
        getOrCreateMetadata().setEventTime(timestamp);
        return this;
    }

    @Override
    public TypedMessageBuilder<T> sequenceId(long sequenceId) {
        checkArgument(sequenceId >= 0);
        getOrCreateMetadata().setSequenceId(sequenceId);
        return this;
    }

    @Override
    public TypedMessageBuilder<T> replicationClusters(List<String> clusters) {
        Objects.requireNonNull(clusters);
        getOrCreateMetadata().clearReplicateTo();
        getOrCreateMetadata().addAllReplicateTos(clusters);
        return this;
    }

    @Override
    public TypedMessageBuilder<T> disableReplication() {
        getOrCreateMetadata().clearReplicateTo();
        getOrCreateMetadata().addReplicateTo("__local__");
        return this;
    }

    @Override
    public TypedMessageBuilder<T> deliverAfter(long delay, TimeUnit unit) {
        return deliverAt(System.currentTimeMillis() + unit.toMillis(delay));
    }

    @Override
    public TypedMessageBuilder<T> deliverAt(long timestamp) {
        getOrCreateMetadata().setDeliverAtTime(timestamp);
        return this;
    }

    @SuppressWarnings("unchecked")
    @Override
    public TypedMessageBuilder<T> loadConf(Map<String, Object> config) {
        config.forEach((key, value) -> {
            switch (key) {
                case CONF_KEY:
                    this.key(checkType(value, String.class));
                    break;
                case CONF_PROPERTIES:
                    this.properties(checkType(value, Map.class));
                    break;
                case CONF_EVENT_TIME:
                    this.eventTime(checkType(value, Long.class));
                    break;
                case CONF_SEQUENCE_ID:
                    this.sequenceId(checkType(value, Long.class));
                    break;
                case CONF_REPLICATION_CLUSTERS:
                    this.replicationClusters(checkType(value, List.class));
                    break;
                case CONF_DISABLE_REPLICATION:
                    boolean disableReplication = checkType(value, Boolean.class);
                    if (disableReplication) {
                        this.disableReplication();
                    }
                    break;
                case CONF_DELIVERY_AFTER_SECONDS:
                    this.deliverAfter(checkType(value, Long.class), TimeUnit.SECONDS);
                    break;
                case CONF_DELIVERY_AT:
                    this.deliverAt(checkType(value, Long.class));
                    break;
                default:
                    throw new RuntimeException("Invalid message config key '" + key + "'");
            }
        });
        return this;
    }

    public MessageMetadata getMetadataBuilder() {
        return getOrCreateMetadata();
    }

    private MessageMetadata getOrCreateMetadata() {
        if (msgMetadata == null) {
            msgMetadata = new MessageMetadata();
        }
        return msgMetadata;
    }

    public Message<T> getMessage() {
        beforeSend();
        return MessageImpl.create(msgMetadata, content, schema, getTopic());
    }

    public long getPublishTime() {
        return getOrCreateMetadata().getPublishTime();
    }

    public boolean hasKey() {
        return getOrCreateMetadata().hasPartitionKey();
    }

    public String getKey() {
        return getOrCreateMetadata().getPartitionKey();
    }

    public ByteBuffer getContent() {
        return content;
    }

    private Optional<KeyValueSchema<?, ?>> getKeyValueSchema() {
        if (schema.getSchemaInfo() != null
                && schema.getSchemaInfo().getType() == SchemaType.KEY_VALUE
                // The schema's class could also be AutoProduceBytesSchema when its type is KEY_VALUE
                && schema instanceof KeyValueSchema) {
            return Optional.of((KeyValueSchema<?, ?>) schema);
        } else {
            return Optional.empty();
        }
    }

    @SuppressWarnings("unchecked")
    private <K, V> void setSeparateKeyValue(T value, KeyValueSchema<K, V> keyValueSchema) {
        checkArgument(value instanceof org.apache.pulsar.common.schema.KeyValue);
        org.apache.pulsar.common.schema.KeyValue<K, V> keyValue =
                (org.apache.pulsar.common.schema.KeyValue<K, V>) value;

        EncodeData keyEncoded = null;
        // set key as the message key
        if (keyValue.getKey() != null) {
            keyEncoded = keyValueSchema.getKeySchema().encode(getTopic(), keyValue.getKey());
            getOrCreateMetadata().setPartitionKey(Base64.getEncoder().encodeToString(keyEncoded.data()));
            getOrCreateMetadata().setPartitionKeyB64Encoded(true);
        } else {
            getOrCreateMetadata().setNullPartitionKey(true);
        }
        hasSeparatedKeyMetadata = true;

        EncodeData valueEncoded = null;
        // set value as the payload
        if (keyValue.getValue() != null) {
            valueEncoded = keyValueSchema.getValueSchema().encode(getTopic(), keyValue.getValue());
            content = ByteBuffer.wrap(valueEncoded.data());
        } else {
            getOrCreateMetadata().setNullValue(true);
        }

        byte[] schemaId = KeyValue.generateKVSchemaId(
                keyEncoded != null && keyEncoded.hasSchemaId() ? keyEncoded.schemaId() : null,
                valueEncoded != null && valueEncoded.hasSchemaId() ? valueEncoded.schemaId() : null);
        if (isValidSchemaId(schemaId)) {
            getOrCreateMetadata().setSchemaId(SchemaIdUtil.addMagicHeader(schemaId, true));
        }
    }

    private String getTopic() {
        return producer != null ? producer.getTopic() : null;
    }

    private void buildPayloadAndMetadata() {
        content = EMPTY_CONTENT;
        if (msgMetadata != null) {
            msgMetadata.clearNullValue();
            msgMetadata.clearSchemaId();
            if (hasSeparatedKeyMetadata) {
                msgMetadata.clearPartitionKey();
                msgMetadata.clearPartitionKeyB64Encoded();
                msgMetadata.clearNullPartitionKey();
                hasSeparatedKeyMetadata = false;
            }
        }

        if (encodedValue != null) {
            content = ByteBuffer.wrap(encodedValue.data());
            if (encodedValue.hasSchemaId()) {
                getOrCreateMetadata().setSchemaId(SchemaIdUtil.addMagicHeader(encodedValue.schemaId(), false));
            }
        } else if (value == null) {
            getOrCreateMetadata().setNullValue(true);
        } else {
            AtomicBoolean isKeyValueSchema = new AtomicBoolean(false);
            getKeyValueSchema().map(keyValueSchema -> {
                isKeyValueSchema.set(true);
                if (keyValueSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
                    setSeparateKeyValue(value, keyValueSchema);
                    return this;
                } else {
                    return null;
                }
            }).orElseGet(() -> {
                EncodeData encodeData = schema.encode(getTopic(), value);
                content = ByteBuffer.wrap(encodeData.data());
                if (encodeData.hasSchemaId()) {
                    getOrCreateMetadata().setSchemaId(
                            SchemaIdUtil.addMagicHeader(encodeData.schemaId(), isKeyValueSchema.get()));
                }
                return this;
            });
        }
    }

}
