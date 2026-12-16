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
package org.apache.pulsar.client.impl.schema.generic;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.client.impl.schema.SchemaTestUtils.newFoo;
import static org.apache.pulsar.client.impl.schema.SchemaTestUtils.newKeyValueDecoder;
import static org.apache.pulsar.client.impl.schema.SchemaTestUtils.verifyFooKeyValueRoundTrips;
import static org.apache.pulsar.client.impl.schema.SchemaTestUtils.verifyFooRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.CustomLog;
import org.apache.avro.AvroRuntimeException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.client.api.schema.RecordSchemaBuilder;
import org.apache.pulsar.client.api.schema.SchemaBuilder;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.client.impl.schema.SchemaInfoImpl;
import org.apache.pulsar.client.impl.schema.SchemaTestUtils.Foo;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.common.schema.SchemaType;
import org.testng.annotations.Test;

/**
 * Unit testing generic schemas.
 */
@CustomLog
public class GenericSchemaTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testGenericAvroSchema() {
        Schema<Foo> encodeSchema = Schema.AVRO(Foo.class);
        GenericSchema decodeSchema = GenericAvroSchema.of(encodeSchema.getSchemaInfo());
        testEncodeAndDecodeGenericRecord(encodeSchema, decodeSchema);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGenericJsonSchema() {
        Schema<Foo> encodeSchema = Schema.JSON(Foo.class);
        GenericSchema decodeSchema = GenericJsonSchema.of(encodeSchema.getSchemaInfo());
        testEncodeAndDecodeGenericRecord(encodeSchema, decodeSchema);
    }

    @Test
    public void testUnionSchema() {
        SchemaInfoImpl schemaInfo = new SchemaInfoImpl();
        schemaInfo.setType(SchemaType.AVRO);
        schemaInfo.setSchema(("[{\n"
                + "\"namespace\": \"org.apache.pulsar.schema.compatibility.TestA\",\n"
                + "\"type\": \"enum\",\n"
                + "\"name\": \"EventSource\",\n"
                + "\"symbols\": [\"AUTO_EVENTING\", \"HOODLUM\", \"OPTA\", \"ISD\", \"LIVE_STATS\", \"NGSS\", "
                + "\"UNIFIED\"]\n"
                + "}, {\n"
                + "\"namespace\": \"org.apache.pulsar.schema.compatibility.TestB\",\n"
                + "\"type\": \"enum\",\n"
                + "\"name\": \"PeriodType\",\n"
                + "\"symbols\": [\"REGULAR\", \"EXTRA_TIME\"]\n"
                + "}]").getBytes(UTF_8));
        try {
            GenericJsonSchema.of(schemaInfo);
            fail("expected an not-supported exception");
        } catch (AvroRuntimeException e) {
            assertTrue(e.getMessage().contains("simple-type:[UNION] is not supported"));
        }
    }

    @Test
    public void testAutoAvroSchema() {
        // configure encode schema
        Schema<Foo> encodeSchema = Schema.AVRO(Foo.class);

        // configure the schema info provider
        MultiVersionSchemaInfoProvider multiVersionGenericSchemaProvider = mock(MultiVersionSchemaInfoProvider.class);
        when(multiVersionGenericSchemaProvider.getSchemaByVersion(any(byte[].class)))
            .thenReturn(CompletableFuture.completedFuture(encodeSchema.getSchemaInfo()));

        // configure decode schema
        AutoConsumeSchema decodeSchema = new AutoConsumeSchema();
        decodeSchema.configureSchemaInfo(
            "test-topic", "topic", encodeSchema.getSchemaInfo()
        );
        decodeSchema.setSchemaInfoProvider(multiVersionGenericSchemaProvider);

        testEncodeAndDecodeGenericRecord(encodeSchema, decodeSchema);
    }

    @Test
    public void testAutoJsonSchema() {
        // configure the schema info provider
        MultiVersionSchemaInfoProvider multiVersionSchemaInfoProvider = mock(MultiVersionSchemaInfoProvider.class);
        GenericSchema genericAvroSchema = GenericAvroSchema.of(Schema.JSON(Foo.class).getSchemaInfo());
        when(multiVersionSchemaInfoProvider.getSchemaByVersion(any(byte[].class)))
                .thenReturn(CompletableFuture.completedFuture(genericAvroSchema.getSchemaInfo()));

        // configure encode schema
        Schema<Foo> encodeSchema = Schema.JSON(Foo.class);

        // configure decode schema
        AutoConsumeSchema decodeSchema = new AutoConsumeSchema();
        decodeSchema.configureSchemaInfo("test-topic", "topic", encodeSchema.getSchemaInfo());
        decodeSchema.setSchemaInfoProvider(multiVersionSchemaInfoProvider);

        testEncodeAndDecodeGenericRecord(encodeSchema, decodeSchema);
    }

    private void testEncodeAndDecodeGenericRecord(Schema<Foo> encodeSchema,
                                                  Schema<GenericRecord> decodeSchema) {
        int numRecords = 10;
        for (int i = 0; i < numRecords; i++) {
            Foo foo = newFoo(i);
            byte[] data = encodeSchema.encode(foo);

            log.info().attr("data", new String(data, UTF_8)).log("Decoding");

            GenericRecord record;
            if (decodeSchema instanceof AutoConsumeSchema) {
                record = decodeSchema.decode(data, new LongSchemaVersion(0L).bytes());
            } else {
                record = decodeSchema.decode(data);
            }
            verifyFooRecord(record, i);
        }
    }

    @Test
    public void testKeyValueSchema() {
        verifyFooKeyValueRoundTrips(new LongSchemaVersion(1L));
    }

    @Test
    public void testKeyValueWithDistinctSchemas() {
        for (SchemaType type : List.of(SchemaType.JSON, SchemaType.AVRO)) {
            // Keep the wire types identical so using the wrong schema can still decode successfully.
            GenericSchema<GenericRecord> keySchema = singleIntSchema("keyId", type);
            GenericSchema<GenericRecord> valueSchema = singleIntSchema("valueId", type);
            Schema<KeyValue<GenericRecord, GenericRecord>> encoder =
                    KeyValueSchemaImpl.of(keySchema, valueSchema);
            Schema<KeyValue<GenericRecord, GenericRecord>> decoder = newKeyValueDecoder(encoder.getSchemaInfo());

            GenericRecord key = keySchema.newRecordBuilder().set("keyId", 1).build();
            GenericRecord value = valueSchema.newRecordBuilder().set("valueId", 2).build();
            byte[] data = encoder.encode(new KeyValue<>(key, value));
            KeyValue<GenericRecord, GenericRecord> kv = decoder.decode(data, new LongSchemaVersion(1L).bytes());

            assertThat(kv.getKey().getFields()).as("%s key fields", type).isEqualTo(keySchema.getFields());
            assertThat(kv.getValue().getFields()).as("%s value fields", type).isEqualTo(valueSchema.getFields());
            assertThat(kv.getKey().getField("keyId")).isEqualTo(1);
            assertThat(kv.getValue().getField("valueId")).isEqualTo(2);
        }
    }

    private static GenericSchema<GenericRecord> singleIntSchema(String fieldName, SchemaType type) {
        RecordSchemaBuilder builder = SchemaBuilder.record(fieldName);
        builder.field(fieldName).type(SchemaType.INT32);
        return Schema.generic(builder.build(type));
    }
}
