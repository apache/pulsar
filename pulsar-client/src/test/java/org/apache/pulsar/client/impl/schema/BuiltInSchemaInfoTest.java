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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.protocol.schema.SchemaHash;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The instances of the built-in schemas are shared, so nobody may change their {@link SchemaInfo}.
 */
public class BuiltInSchemaInfoTest {

    @DataProvider
    public static Object[][] builtInSchemaInfos() {
        return new Object[][] {
                {"BYTES", Schema.BYTES.getSchemaInfo(), "Bytes", SchemaType.BYTES},
                {"BYTEBUFFER", Schema.BYTEBUFFER.getSchemaInfo(), "ByteBuffer", SchemaType.BYTES},
                {"BYTEBUF", ByteBufSchema.of().getSchemaInfo(), "ByteBuf", SchemaType.BYTES},
                {"STRING", Schema.STRING.getSchemaInfo(), "String", SchemaType.STRING},
                {"INT8", Schema.INT8.getSchemaInfo(), "INT8", SchemaType.INT8},
                {"INT16", Schema.INT16.getSchemaInfo(), "INT16", SchemaType.INT16},
                {"INT32", Schema.INT32.getSchemaInfo(), "INT32", SchemaType.INT32},
                {"INT64", Schema.INT64.getSchemaInfo(), "INT64", SchemaType.INT64},
                {"BOOL", Schema.BOOL.getSchemaInfo(), "Boolean", SchemaType.BOOLEAN},
                {"FLOAT", Schema.FLOAT.getSchemaInfo(), "Float", SchemaType.FLOAT},
                {"DOUBLE", Schema.DOUBLE.getSchemaInfo(), "Double", SchemaType.DOUBLE},
                {"DATE", Schema.DATE.getSchemaInfo(), "Date", SchemaType.DATE},
                {"TIME", Schema.TIME.getSchemaInfo(), "Time", SchemaType.TIME},
                {"TIMESTAMP", Schema.TIMESTAMP.getSchemaInfo(), "Timestamp", SchemaType.TIMESTAMP},
                {"INSTANT", Schema.INSTANT.getSchemaInfo(), "Instant", SchemaType.INSTANT},
                {"LOCAL_DATE", Schema.LOCAL_DATE.getSchemaInfo(), "LocalDate", SchemaType.LOCAL_DATE},
                {"LOCAL_TIME", Schema.LOCAL_TIME.getSchemaInfo(), "LocalTime", SchemaType.LOCAL_TIME},
                {"LOCAL_DATE_TIME", Schema.LOCAL_DATE_TIME.getSchemaInfo(), "LocalDateTime",
                        SchemaType.LOCAL_DATE_TIME},
                {"AUTO_CONSUME", AutoConsumeSchema.SCHEMA_INFO, "AutoConsume", SchemaType.AUTO_CONSUME},
                {"KV_BYTES", Schema.KV_BYTES().getSchemaInfo(), "KeyValue", SchemaType.KEY_VALUE},
        };
    }

    @Test(dataProvider = "builtInSchemaInfos")
    public void testCannotBeChanged(String description, SchemaInfo schemaInfo, String name, SchemaType type) {
        SchemaInfoImpl impl = (SchemaInfoImpl) schemaInfo;
        SchemaInfo before = mutableCopy(schemaInfo);
        // Each setter gets the current value, so that a failure doesn't affect other tests in the same JVM.
        assertThatThrownBy(() -> impl.setName(impl.getName())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.setSchema(impl.getSchema())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.setType(impl.getType())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.setTimestamp(impl.getTimestamp()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.setProperties(impl.getProperties()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.setSchemaHash(impl.getSchemaHash()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> impl.getProperties().put("key", "value"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(schemaInfo).isEqualTo(before);
        assertThat(schemaInfo.getName()).isEqualTo(name);
        assertThat(schemaInfo.getType()).isEqualTo(type);
    }

    @Test
    public void testSchemaDataCannotBeChanged() {
        SchemaInfo schemaInfo = Schema.KV_BYTES().getSchemaInfo();
        byte[] expected = schemaInfo.getSchema().clone();
        byte[] exposed = schemaInfo.getSchema();
        assertThat(exposed).isNotEmpty();
        exposed[0]++;
        try {
            assertThat(schemaInfo.getSchema()).isEqualTo(expected);
        } finally {
            exposed[0]--;
        }
    }

    // The type of the instance must not make a difference to code that compares or serializes schema infos.
    @Test(dataProvider = "builtInSchemaInfos")
    public void testBehavesLikeMutableSchemaInfo(String description, SchemaInfo schemaInfo, String name,
                                                 SchemaType type) throws Exception {
        SchemaInfo copy = mutableCopy(schemaInfo);
        assertThat(schemaInfo).isEqualTo(copy).hasSameHashCodeAs(copy);
        assertThat(copy).isEqualTo(schemaInfo);
        assertThat(schemaInfo.toString()).isEqualTo(copy.toString());
        assertThat(schemaInfo.getSchemaDefinition()).isEqualTo(copy.getSchemaDefinition());
        assertThat(SchemaHash.of(schemaInfo)).isEqualTo(SchemaHash.of(copy));
        String json = ObjectMapperFactory.getMapper().writer().writeValueAsString(schemaInfo);
        assertThat(json).isEqualTo(ObjectMapperFactory.getMapper().writer().writeValueAsString(copy));
    }

    @Test
    public void testOtherSchemaInfosCanStillBeChanged() {
        SchemaInfoImpl schemaInfo = (SchemaInfoImpl) Schema.JSON(SchemaTestUtils.Foo.class).getSchemaInfo();
        Map<String, String> properties = new HashMap<>(Map.of("key", "value"));
        assertThat(schemaInfo.setTimestamp(1).setProperties(properties)).isSameAs(schemaInfo);
        assertThat(schemaInfo.getTimestamp()).isEqualTo(1);
        assertThat(schemaInfo.getProperties()).isEqualTo(properties);
    }

    private static SchemaInfo mutableCopy(SchemaInfo schemaInfo) {
        return new SchemaInfoImpl(schemaInfo.getName(), schemaInfo.getSchema().clone(), schemaInfo.getType(),
                schemaInfo.getTimestamp(), new HashMap<>(schemaInfo.getProperties()));
    }
}
