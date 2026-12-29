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
package org.apache.pulsar.client.impl.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.apache.avro.reflect.AvroDefault;
import org.apache.avro.reflect.Nullable;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.impl.schema.generic.MultiVersionSchemaInfoProvider;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;

/**
 * Test fixtures for Avro and JSON schemas.
 */
public class SchemaTestUtils {

    @Data
    public static class Foo {
        @Nullable
        private String field1;
        @Nullable
        private String field2;
        private int field3;
        @Nullable
        private Bar field4;
        @Nullable
        private Color color;
        @AvroDefault("\"defaultValue\"")
        private String fieldUnableNull;
    }

    @Data
    public static class FooV2 {
        @Nullable
        private String field1;
        private int field3;
    }

    @Data
    public static class Bar {
        private boolean field1;
    }

    @Data
    public static class NestedBar {
        private boolean field1;
        private Bar nested;
    }

    @Data
    public static class NestedBarList {
        private boolean field1;
        private List<Bar> list;
    }

    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class DerivedFoo extends Foo {
        private String field5;
        private int field6;
        private Foo foo;
    }

    public enum  Color {
        RED,
        BLUE
    }

    @Data
    @EqualsAndHashCode(callSuper = false)
    public static class DerivedDerivedFoo extends DerivedFoo {
        private String field7;
        private int field8;
        private DerivedFoo derivedFoo;
        private Foo foo2;
    }

    public static final String SCHEMA_AVRO_NOT_ALLOW_NULL = "{\"type\":\"record\",\"name\":\"Foo\",\"namespace\":"
            + "\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\",\"string\"],"
            + "\"default\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":[\"null\","
            + "{\"type\":\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":\"boolean\"}]}],"
            + "\"default\":null},{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\",\"symbols"
            + "\":[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":\"string\",\"default\":"
            + "\"defaultValue\"}]}";

    public static final String SCHEMA_AVRO_ALLOW_NULL = "{\"type\":\"record\",\"name\":\"Foo\",\"namespace\":"
            + "\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\",\"string\"],\"default"
            + "\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":[\"null\",{\"type\":"
            + "\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":\"boolean\"}]}],\"default\":null}"
            + ",{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\",\"symbols\":"
            + "[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":[\"null\",\"string\"],"
            + "\"default\":\"defaultValue\"}]}";

    public static final String SCHEMA_JSON_NOT_ALLOW_NULL = "{\"type\":\"record\",\"name\":\"Foo\",\"namespace\":"
            + "\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\",\"string\"],\"default"
            + "\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":[\"null\",{\"type\":"
            + "\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":\"boolean\"}]}],\"default\":null}"
            + ",{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\",\"symbols\":[\"RED\","
            + "\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":\"string\",\"default\":"
            + "\"defaultValue\"}]}";

    public static final String SCHEMA_JSON_ALLOW_NULL = "{\"type\":\"record\",\"name\":\"Foo\",\"namespace\":"
            + "\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\",\"string\"],\"default"
            + "\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":[\"null\",{\"type\":"
            + "\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":\"boolean\"}]}],\"default\":null},"
            + "{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\",\"symbols\":"
            + "[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":[\"null\",\"string\"],"
            + "\"default\":\"defaultValue\"}]}";

    public static final String KEY_VALUE_SCHEMA_INFO_INCLUDE_PRIMITIVE = "{\"key\":{\"type\":\"record\",\"name\":"
            + "\"Foo\",\"namespace\":\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\""
            + "field1\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":"
            + "[\"null\",\"string\"],\"default\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\","
            + "\"type\":[\"null\",{\"type\":\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "\"boolean\"}]}],\"default\":null},{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":"
            + "\"Color\",\"symbols\":[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":"
            + "[\"null\",\"string\"],\"default\":\"defaultValue\"}]},\"value\":\"\"}";

    public static final String KEY_VALUE_SCHEMA_INFO_NOT_INCLUDE_PRIMITIVE = "{\"key\":{\"type\":\"record\",\"name\":"
            + "\"Foo\",\"namespace\":\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":"
            + "\"field1\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\","
            + "\"string\"],\"default\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":"
            + "[\"null\",{\"type\":\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":"
            + "\"boolean\"}]}],\"default\":null},{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":"
            + "\"Color\",\"symbols\":[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":"
            + "[\"null\",\"string\"],\"default\":\"defaultValue\"}]},\"value\":{\"type\":\"record\",\"name\":\"Foo\","
            + "\"namespace\":\"org.apache.pulsar.client.impl.schema.SchemaTestUtils\",\"fields\":[{\"name\":\"field1\","
            + "\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"field2\",\"type\":[\"null\",\"string\"],"
            + "\"default\":null},{\"name\":\"field3\",\"type\":\"int\"},{\"name\":\"field4\",\"type\":[\"null\","
            + "{\"type\":\"record\",\"name\":\"Bar\",\"fields\":[{\"name\":\"field1\",\"type\":\"boolean\"}]}],"
            + "\"default\":null},{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\","
            + "\"symbols\":[\"RED\",\"BLUE\"]}],\"default\":null},{\"name\":\"fieldUnableNull\",\"type\":[\"null\","
            + "\"string\"],\"default\":\"defaultValue\"}]}}";

    public static final String[] FOO_FIELDS = {
            "field1",
            "field2",
            "field3",
            "field4",
            "color",
            "fieldUnableNull"
    };

    public static final String TEST_MULTI_VERSION_SCHEMA_STRING = "TEST";

    public static final String TEST_MULTI_VERSION_SCHEMA_DEFAULT_STRING = "defaultValue";

    public static Foo newFoo(int i) {
        Foo foo = new Foo();
        foo.setField1("field-1-" + i);
        foo.setField2("field-2-" + i);
        foo.setField3(i);
        Bar bar = new Bar();
        bar.setField1(i % 2 == 0);
        foo.setField4(bar);
        foo.setFieldUnableNull("fieldUnableNull-1-" + i);

        return foo;
    }

    public static void verifyFooRecord(GenericRecord record, int i) {
        assertThat(record.getField("field1")).as("field1").isEqualTo("field-1-" + i);
        assertThat(record.getField("field2")).as("field2").isEqualTo("field-2-" + i);
        assertThat(record.getField("field3")).as("field3").isEqualTo(i);
        assertThat(record.getField("field4")).as("field4").isInstanceOfSatisfying(GenericRecord.class,
                bar -> assertThat(bar.getField("field1")).as("field4.field1").isEqualTo(i % 2 == 0));
        assertThat(record.getField("fieldUnableNull")).as("fieldUnableNull").isEqualTo("fieldUnableNull-1-" + i);
    }

    public static void verifyFooKeyValueRoundTrips(LongSchemaVersion version) {
        List<Schema<Foo>> schemas = List.of(Schema.JSON(Foo.class), Schema.AVRO(Foo.class));
        List<FooIndices> pairs = fooKeyValueIndices();
        for (Schema<Foo> keySchema : schemas) {
            for (Schema<Foo> valueSchema : schemas) {
                Schema<KeyValue<Foo, Foo>> encoder = KeyValueSchemaImpl.of(keySchema, valueSchema);
                Schema<KeyValue<GenericRecord, GenericRecord>> decoder = version == null
                        ? Schema.KeyValue(Schema.generic(keySchema.getSchemaInfo()),
                                Schema.generic(valueSchema.getSchemaInfo()))
                        : newKeyValueDecoder(encoder.getSchemaInfo());
                for (FooIndices indices : pairs) {
                    byte[] data = encoder.encode(new KeyValue<>(newFoo(indices.key()), newFoo(indices.value())));
                    KeyValue<GenericRecord, GenericRecord> kv = version == null
                            ? decoder.decode(data) : decoder.decode(data, version.bytes());
                    assertThat(kv.getKey().getSchemaType()).isEqualTo(keySchema.getSchemaInfo().getType());
                    assertThat(kv.getValue().getSchemaType()).isEqualTo(valueSchema.getSchemaInfo().getType());
                    verifyFooRecord(kv.getKey(), indices.key());
                    verifyFooRecord(kv.getValue(), indices.value());
                }
            }
        }
    }

    public static Schema<KeyValue<GenericRecord, GenericRecord>> newKeyValueDecoder(SchemaInfo schemaInfo) {
        MultiVersionSchemaInfoProvider provider = mock(MultiVersionSchemaInfoProvider.class);
        when(provider.getSchemaByVersion(any(byte[].class))).thenReturn(CompletableFuture.completedFuture(schemaInfo));
        Schema<KeyValue<GenericRecord, GenericRecord>> decoder =
                KeyValueSchemaImpl.of(Schema.AUTO_CONSUME(), Schema.AUTO_CONSUME());
        decoder.configureSchemaInfo("test-topic", "topic", schemaInfo);
        decoder.setSchemaInfoProvider(provider);
        return decoder;
    }

    private record FooIndices(int key, int value) { }

    private static List<FooIndices> fooKeyValueIndices() {
        List<FooIndices> pairs = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            // An odd offset makes the nested Bar.field1 values differ.
            pairs.add(new FooIndices(i, i + 101));
        }

        // Cover both int limits and the two cases where the nested flags match.
        pairs.add(new FooIndices(Integer.MIN_VALUE, -2));
        pairs.add(new FooIndices(-1, Integer.MAX_VALUE));
        return pairs;
    }
}
