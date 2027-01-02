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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Base64;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.SchemaTestUtils;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.mockito.Mock;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit test of {@link TypedMessageBuilderImpl}.
 */
public class TypedMessageBuilderImplTest {

    @Mock
    protected ProducerBase<?> producerBase;

    @Test
    @SuppressWarnings("unchecked")
    public void testDefaultValue() throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        SchemaTestUtils.Foo foo = new SchemaTestUtils.Foo();
        foo.setField1("field1");
        foo.setField2("field2");
        SchemaTestUtils.Bar bar = new SchemaTestUtils.Bar();
        bar.setField1(true);
        KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar> keyValue = new KeyValue<>(foo, bar);

        // Check kv.encoding.type default, not set value
        TypedMessageBuilderImpl<KeyValue<?, ?>>  typedMessageBuilder =
                (TypedMessageBuilderImpl<KeyValue<?, ?>>) typedMessageBuilderImpl.value(keyValue);
        Method method = TypedMessageBuilderImpl.class.getDeclaredMethod("beforeSend");
        method.setAccessible(true);
        method.invoke(typedMessageBuilder);
        ByteBuffer content = typedMessageBuilder.getContent();
        byte[] contentByte = new byte[content.remaining()];
        content.get(contentByte);
        KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>  decodeKeyValue = keyValueSchema.decode(contentByte);
        assertEquals(decodeKeyValue.getKey(), foo);
        assertEquals(decodeKeyValue.getValue(), bar);
        assertFalse(typedMessageBuilderImpl.hasKey());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInlineValue() throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.INLINE);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        SchemaTestUtils.Foo foo = new SchemaTestUtils.Foo();
        foo.setField1("field1");
        foo.setField2("field2");
        SchemaTestUtils.Bar bar = new SchemaTestUtils.Bar();
        bar.setField1(true);
        KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar> keyValue = new KeyValue<>(foo, bar);

        // Check kv.encoding.type INLINE
        TypedMessageBuilderImpl<KeyValue<?, ?>> typedMessageBuilder =
                (TypedMessageBuilderImpl<KeyValue<?, ?>>) typedMessageBuilderImpl.value(keyValue);
        Method method = TypedMessageBuilderImpl.class.getDeclaredMethod("beforeSend");
        method.setAccessible(true);
        method.invoke(typedMessageBuilder);
        ByteBuffer content = typedMessageBuilder.getContent();
        byte[] contentByte = new byte[content.remaining()];
        content.get(contentByte);
        KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar> decodeKeyValue = keyValueSchema.decode(contentByte);
        assertEquals(decodeKeyValue.getKey(), foo);
        assertEquals(decodeKeyValue.getValue(), bar);
        assertFalse(typedMessageBuilderImpl.hasKey());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSeparatedValue() throws Exception {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.SEPARATED);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        SchemaTestUtils.Foo foo = new SchemaTestUtils.Foo();
        foo.setField1("field1");
        foo.setField2("field2");
        SchemaTestUtils.Bar bar = new SchemaTestUtils.Bar();
        bar.setField1(true);
        KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar> keyValue = new KeyValue<>(foo, bar);

        // Check kv.encoding.type SEPARATED
        TypedMessageBuilderImpl<?> typedMessageBuilder =
                (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.value(keyValue);
        Method method = TypedMessageBuilderImpl.class.getDeclaredMethod("beforeSend");
        method.setAccessible(true);
        method.invoke(typedMessageBuilder);
        ByteBuffer content = typedMessageBuilder.getContent();
        byte[] contentByte = new byte[content.remaining()];
        content.get(contentByte);
        assertTrue(typedMessageBuilderImpl.hasKey());
        assertEquals(typedMessageBuilderImpl.getKey(),
                Base64.getEncoder().encodeToString(fooSchema.encode(foo)));
        assertEquals(barSchema.decode(contentByte), bar);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyEncodingTypeDefault() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        TypedMessageBuilderImpl<?> typedMessageBuilder =
                (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.key("default");
        assertEquals(typedMessageBuilder.getKey(), "default");
        assertFalse(typedMessageBuilder.getMetadataBuilder().isPartitionKeyB64Encoded());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyEncodingTypeInline() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.INLINE);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        TypedMessageBuilderImpl<?> typedMessageBuilder =
                (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.key("inline");
        assertEquals(typedMessageBuilder.getKey(), "inline");
        assertFalse(typedMessageBuilder.getMetadataBuilder().isPartitionKeyB64Encoded());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyEncodingTypeSeparated() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.SEPARATED);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);


        try {
            TypedMessageBuilderImpl<?> typedMessageBuilder =
                    (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.key("separated");
            fail("This should fail");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage()
                    .contains("This method is not allowed to set keys when in encoding type is SEPARATED"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyBytesEncodingTypeDefault() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        TypedMessageBuilderImpl<?> typedMessageBuilder =
                (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.keyBytes("default".getBytes());
        assertEquals(typedMessageBuilder.getKey(), Base64.getEncoder().encodeToString("default".getBytes()));
        assertTrue(typedMessageBuilder.getMetadataBuilder().isPartitionKeyB64Encoded());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyBytesEncodingTypeInline() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.INLINE);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);

        TypedMessageBuilderImpl<?> typedMessageBuilder =
                (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.keyBytes("inline".getBytes());
        assertEquals(typedMessageBuilder.getKey(), Base64.getEncoder().encodeToString("inline".getBytes()));
        assertTrue(typedMessageBuilder.getMetadataBuilder().isPartitionKeyB64Encoded());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetKeyBytesEncodingTypeSeparated() {
        producerBase = mock(ProducerBase.class);

        AvroSchema<SchemaTestUtils.Foo> fooSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Foo>builder().withPojo(SchemaTestUtils.Foo.class).build());
        AvroSchema<SchemaTestUtils.Bar> barSchema = AvroSchema.of(
                SchemaDefinition.<SchemaTestUtils.Bar>builder().withPojo(SchemaTestUtils.Bar.class).build());

        Schema<KeyValue<SchemaTestUtils.Foo, SchemaTestUtils.Bar>> keyValueSchema =
                Schema.KeyValue(fooSchema, barSchema, KeyValueEncodingType.SEPARATED);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilderImpl typedMessageBuilderImpl = new TypedMessageBuilderImpl(producerBase, keyValueSchema);


        try {
            TypedMessageBuilderImpl<?> typedMessageBuilder =
                    (TypedMessageBuilderImpl<?>) typedMessageBuilderImpl.keyBytes("separated".getBytes());
            fail("This should fail");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage()
                    .contains("This method is not allowed to set keys when in encoding type is SEPARATED"));
        }
    }

    @Test
    public void testClearedKeyUsesRoundRobinRouting() {
        var builder = new TypedMessageBuilderImpl<byte[]>(null, Schema.BYTES);
        builder.key("a").key(null).value(new byte[] {1});
        var message = (MessageImpl<byte[]>) builder.getMessage();
        try {
            // "a" hashes to partition 1, whereas the first unkeyed message goes to partition 0.
            var router = new RoundRobinPartitionMessageRouterImpl(HashingScheme.JavaStringHash, 0, false, 1);
            assertThat(router.choosePartition(message, new TopicMetadataImpl(2))).isZero();
            assertThat(message.hasKey()).isFalse();
            assertThat(message.getKey()).isNull();
            assertThat(message.getMessageBuilder().isNullPartitionKey()).isTrue();
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @Test
    public void testReplaceNullKeyWithBytes() {
        var builder = new TypedMessageBuilderImpl<byte[]>(null, Schema.BYTES);
        builder.key(null).keyBytes(new byte[] {1, 2}).value(new byte[] {1});
        var message = (MessageImpl<byte[]>) builder.getMessage();
        try {
            assertThat(message.getKey()).isEqualTo("AQI=");
            assertThat(message.getKeyBytes()).containsExactly(1, 2);
            assertThat(message.hasBase64EncodedKey()).isTrue();
            assertThat(message.getMessageBuilder().hasNullPartitionKey()).isFalse();
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @Test
    public void testClearBinaryKeyAndSetEmptyStringKey() {
        var builder = new TypedMessageBuilderImpl<byte[]>(null, Schema.BYTES);
        builder.orderingKey(new byte[] {3}).keyBytes(new byte[] {1, 2}).keyBytes(null);
        var metadata = builder.getMetadataBuilder();
        assertThat(metadata.hasPartitionKey()).isFalse();
        assertThat(metadata.hasPartitionKeyB64Encoded()).isFalse();
        assertThat(metadata.isNullPartitionKey()).isTrue();
        assertThat(metadata.getOrderingKey()).containsExactly(3);

        builder.key("");
        assertThat(metadata.hasPartitionKey()).isTrue();
        assertThat(metadata.getPartitionKey()).isEmpty();
        assertThat(metadata.isPartitionKeyB64Encoded()).isFalse();
        assertThat(metadata.hasNullPartitionKey()).isFalse();
        assertThat(metadata.getOrderingKey()).containsExactly(3);
    }

    @Test
    public void testGetMessageWithNullProducer() {
        TypedMessageBuilderImpl<byte[]> builder = new TypedMessageBuilderImpl<>(null, Schema.BYTES);
        var data = "test".getBytes();
        builder.value(data);
        var message = builder.getMessage();
        assertEquals(message.getValue(), data);
    }

    @Test
    public void testMetadataRemainsIndependentWhenBuilderIsReused() {
        TypedMessageBuilderImpl<byte[]> builder = new TypedMessageBuilderImpl<>(null, Schema.BYTES);
        builder.value(new byte[] {1});
        MessageImpl<byte[]> first = (MessageImpl<byte[]>) builder.getMessage();
        MessageImpl<byte[]> second = null;
        MessageImpl<byte[]> third = null;
        try {
            // Producer-generated metadata on an emitted message must not become builder state.
            first.getMessageBuilder().setPublishTime(1234);
            builder.key("key").property("name", "value").sequenceId(5);
            second = (MessageImpl<byte[]>) builder.getMessage();
            assertFalse(first.hasKey());
            assertTrue(first.getProperties().isEmpty());
            assertEquals(first.getPublishTime(), 1234L);
            assertEquals(second.getKey(), "key");
            assertEquals(second.getProperty("name"), "value");
            assertEquals(second.getSequenceId(), 5L);
            assertFalse(second.getMessageBuilder().hasPublishTime());

            // A retained metadata accessor still updates future messages, not already emitted ones.
            var metadata = builder.getMetadataBuilder();
            metadata.setPartitionKey("changed");
            third = (MessageImpl<byte[]>) builder.getMessage();
            assertEquals(second.getKey(), "key");
            assertEquals(third.getKey(), "changed");
            assertFalse(third.getMessageBuilder().hasPublishTime());
        } finally {
            first.getDataBuffer().release();
            first.recycle();
            if (second != null) {
                second.getDataBuffer().release();
                second.recycle();
            }
            if (third != null) {
                third.getDataBuffer().release();
                third.recycle();
            }
        }
    }

    @Test
    public void testNullValueMaterializesMetadata() {
        TypedMessageBuilderImpl<byte[]> builder = new TypedMessageBuilderImpl<>(null, Schema.BYTES);
        builder.value(null);
        MessageImpl<byte[]> message = (MessageImpl<byte[]>) builder.getMessage();
        try {
            assertTrue(message.getMessageBuilder().isNullValue());
            assertFalse(message.hasKey());
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @DataProvider
    public Object[][] valueTransitions() {
        return new Object[][] {{null, "v"}, {"v", null}};
    }

    @Test(dataProvider = "valueTransitions")
    public void testReuseBuilderWithNullableValue(String first, String second) {
        var builder = new TypedMessageBuilderImpl<>(null, Schema.STRING);
        builder.key("k").property("name", "value");
        builder.value(first);
        var firstMessage = (MessageImpl<String>) builder.getMessage();
        firstMessage.getDataBuffer().release();
        firstMessage.recycle();

        builder.value(second);
        var message = (MessageImpl<String>) builder.getMessage();
        try {
            assertThat(message.getValue()).isEqualTo(second);
            assertThat(message.getDataBuffer().readableBytes()).isEqualTo(second == null ? 0 : 1);
            assertThat(message.getKey()).isEqualTo("k");
            assertThat(message.getProperty("name")).isEqualTo("value");
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @DataProvider
    public Object[][] separatedKeyValueTransitions() {
        var present = new KeyValue<>("k", "v");
        var nullKey = new KeyValue<>(null, "v");
        var nullValue = new KeyValue<>("k", null);
        var empty = new KeyValue<>("", "");
        var bothNull = new KeyValue<String, String>(null, null);
        return new Object[][] {
                {nullKey, present}, {present, nullKey}, {nullValue, present}, {present, nullValue},
                {bothNull, empty}, {empty, bothNull},
                {present, null}, {null, present}
        };
    }

    @Test(dataProvider = "separatedKeyValueTransitions")
    public void testReuseBuilderWithSeparatedKeyValue(KeyValue<String, String> first, KeyValue<String, String> second) {
        var schema = Schema.KeyValue(Schema.STRING, Schema.STRING, KeyValueEncodingType.SEPARATED);
        var builder = new TypedMessageBuilderImpl<>(null, schema);
        builder.value(first);
        var firstMessage = (MessageImpl<KeyValue<String, String>>) builder.getMessage();
        firstMessage.getDataBuffer().release();
        firstMessage.recycle();

        builder.value(second);
        var message = (MessageImpl<KeyValue<String, String>>) builder.getMessage();
        try {
            var expected = second == null ? new KeyValue<String, String>(null, null) : second;
            assertThat(message.getValue()).isEqualTo(expected);
            assertThat(message.hasKey()).isEqualTo(expected.getKey() != null);
            assertThat(message.hasBase64EncodedKey()).isEqualTo(expected.getKey() != null);
            int expectedSize = expected.getValue() == null ? 0 : Schema.STRING.encode(expected.getValue()).length;
            assertThat(message.getDataBuffer().readableBytes()).isEqualTo(expectedSize);
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @Test
    public void testSnapshotPreservesSeparatedKeyValue() {
        var schema = Schema.KeyValue(Schema.STRING, Schema.STRING, KeyValueEncodingType.SEPARATED);
        var builder = new TypedMessageBuilderImpl<>(null, schema);
        var value = new KeyValue<>("order-001", "paid");
        builder.value(value);
        builder.snapshotValue();

        var message = (MessageImpl<KeyValue<String, String>>) builder.getMessage();
        try {
            assertThat(message.getValue()).isEqualTo(value);
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @Test
    public void testReplaceKeyValueAfterSnapshot() {
        var schema = Schema.KeyValue(Schema.STRING, Schema.STRING, KeyValueEncodingType.SEPARATED);
        var builder = new TypedMessageBuilderImpl<>(null, schema);
        builder.value(new KeyValue<>("first-key", "first-value"));
        builder.snapshotValue();
        var firstMessage = (MessageImpl<?>) builder.getMessage();
        firstMessage.getDataBuffer().release();
        firstMessage.recycle();

        var replacement = new KeyValue<String, String>(null, "second-value");
        builder.value(replacement);
        var message = (MessageImpl<KeyValue<String, String>>) builder.getMessage();
        try {
            assertThat(message.getValue()).isEqualTo(replacement);
            assertThat(message.hasKey()).isFalse();
            assertThat(message.hasBase64EncodedKey()).isFalse();
            assertThat(message.getMessageBuilder().isNullPartitionKey()).isTrue();
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @DataProvider
    public Object[][] snapshotReplacementModes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "snapshotReplacementModes")
    public void testReplaceEncodedValueAfterSnapshot(boolean useEncodedReplacement) {
        var builder = new TypedMessageBuilderImpl<>(null, Schema.BYTES);
        builder.encodedValue(new EncodeData(new byte[] {1}, new byte[] {2}));
        builder.snapshotValue();
        assertThat(builder.getMetadataBuilder().hasSchemaId()).isTrue();

        byte[] replacement = {3};
        if (useEncodedReplacement) {
            builder.encodedValue(new EncodeData(replacement));
        } else {
            builder.value(replacement);
        }
        var message = (MessageImpl<byte[]>) builder.getMessage();
        try {
            assertThat(message.getData()).containsExactly(3);
            assertThat(message.getSchemaId()).isEmpty();
        } finally {
            message.getDataBuffer().release();
            message.recycle();
        }
    }

    @Test
    public void testReuseBuilderWithAndWithoutSchemaId() {
        var builder = new TypedMessageBuilderImpl<>(null, Schema.BYTES);
        builder.encodedValue(new EncodeData(new byte[] {1}, new byte[] {2}));
        var first = (MessageImpl<byte[]>) builder.getMessage();
        try {
            assertThat(first.getSchemaId()).isPresent();
        } finally {
            first.getDataBuffer().release();
            first.recycle();
        }

        builder.encodedValue(new EncodeData(new byte[] {3}));
        var second = (MessageImpl<byte[]>) builder.getMessage();
        try {
            assertThat(second.getSchemaId()).isEmpty();
        } finally {
            second.getDataBuffer().release();
            second.recycle();
        }
    }

}
