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
package org.apache.pulsar.broker.service.schema.validator;

import static java.nio.charset.StandardCharsets.UTF_8;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.module.jsonSchema.JsonSchemaGenerator;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.client.impl.schema.SchemaInfoImpl;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SchemaDataValidatorTest {

    private static class Foo {
        int field;
    }

    @DataProvider(name = "primitiveSchemas")
    public static Object[][] primitiveSchemas() {
        return new Object[][] {
            { SchemaType.STRING },
            { SchemaType.BOOLEAN },
            { SchemaType.INT8 },
            { SchemaType.INT16 },
            { SchemaType.INT32 },
            { SchemaType.INT64 },
            { SchemaType.FLOAT },
            { SchemaType.DOUBLE },
            { SchemaType.DATE },
            { SchemaType.TIME },
            { SchemaType.TIMESTAMP },
            { SchemaType.INSTANT },
            { SchemaType.LOCAL_DATE },
            { SchemaType.LOCAL_TIME },
            { SchemaType.LOCAL_DATE_TIME },
        };
    }

    @DataProvider(name = "clientSchemas")
    public static Object[][] clientSchemas() {
        return new Object[][] {
            { SchemaType.AUTO_CONSUME },
            { SchemaType.AUTO_PUBLISH },
            { SchemaType.AUTO },
        };
    }

    @DataProvider(name = "structSchemas")
    public static Object[][] structSchemas() {
        return new Object[][] {
            { SchemaType.AVRO },
            { SchemaType.JSON },
            { SchemaType.PROTOBUF },
        };
    }

    @Test(dataProvider = "primitiveSchemas")
    public void testPrimitiveValidatorSuccess(SchemaType type) throws Exception {
        SchemaData data = SchemaData.builder()
            .type(type)
            .data(new byte[0])
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(dataProvider = "primitiveSchemas", expectedExceptions = InvalidSchemaDataException.class)
    public void testPrimitiveValidatorInvalid(SchemaType type) throws Exception {
        SchemaData data = SchemaData.builder()
            .type(type)
            .data(new byte[10])
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(dataProvider = "clientSchemas", expectedExceptions = InvalidSchemaDataException.class)
    public void testValidateClientSchemas(SchemaType type) throws Exception {
        SchemaData data = SchemaData.builder()
            .type(type)
            .data(new byte[0])
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @DataProvider(name = "malformedKeyValueSchemaData")
    public static Object[][] malformedKeyValueSchemaData() {
        return new Object[][] {
            // empty
            { new byte[0] },
            // shorter than the 4-byte key length
            { new byte[] { 0, 0 } },
            // key length larger than the remaining data
            { ByteBuffer.allocate(4).putInt(100).array() },
            // negative key length other than -1
            { ByteBuffer.allocate(4).putInt(-2).array() },
            // key without the value length
            { ByteBuffer.allocate(4).putInt(0).array() },
        };
    }

    @Test
    public void testKeyValueValidatorSuccess() throws Exception {
        SchemaInfo kvSchemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo(
            Schema.STRING, Schema.INT32, KeyValueEncodingType.SEPARATED);
        SchemaDataValidator.validateSchemaData(SchemaData.fromSchemaInfo(kvSchemaInfo));
    }

    @Test(dataProvider = "malformedKeyValueSchemaData", expectedExceptions = InvalidSchemaDataException.class)
    public void testKeyValueValidatorInvalid(byte[] schemaData) throws Exception {
        SchemaData data = SchemaData.builder()
            .type(SchemaType.KEY_VALUE)
            .data(schemaData)
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @DataProvider(name = "malformedKeyValueSubSchemas")
    public static Object[][] malformedKeyValueSubSchemas() {
        SchemaInfo kvSchemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo(
            Schema.STRING, Schema.INT32, KeyValueEncodingType.SEPARATED);
        Map<String, String> unknownKeyType = new HashMap<>(kvSchemaInfo.getProperties());
        unknownKeyType.put("key.schema.type", "NOT_A_TYPE");
        return new Object[][] {
            // well-formed data, but the key schema type property is not a schema type
            { kvSchemaInfo.getSchema(), unknownKeyType },
            // null (-1 length) key data for a KEY_VALUE key schema
            { ByteBuffer.allocate(8).putInt(-1).putInt(0).array(),
                Collections.singletonMap("key.schema.type", SchemaType.KEY_VALUE.name()) },
        };
    }

    @Test
    public void testKeyValueValidatorNullKeyAndValue() throws Exception {
        // -1 lengths encode null key and value data, which is valid for BYTES sub-schemas
        SchemaData data = SchemaData.builder()
            .type(SchemaType.KEY_VALUE)
            .data(ByteBuffer.allocate(8).putInt(-1).putInt(-1).array())
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(dataProvider = "malformedKeyValueSubSchemas", expectedExceptions = InvalidSchemaDataException.class)
    public void testKeyValueValidatorInvalidSubSchema(byte[] schemaData, Map<String, String> props)
            throws Exception {
        SchemaData data = SchemaData.builder()
            .type(SchemaType.KEY_VALUE)
            .data(schemaData)
            .props(props)
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testKeyValueValidatorInvalidNestedKeyValue() throws Exception {
        SchemaInfo emptyKeyValueSchemaInfo = SchemaInfoImpl.builder()
            .name("KeyValue")
            .type(SchemaType.KEY_VALUE)
            .schema(new byte[0])
            .build();
        SchemaInfo kvSchemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo(
            "KeyValue", emptyKeyValueSchemaInfo, Schema.STRING.getSchemaInfo(), KeyValueEncodingType.SEPARATED);
        SchemaDataValidator.validateSchemaData(SchemaData.fromSchemaInfo(kvSchemaInfo));
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testKeyValueSchemaWithInvalidEncodingTypeRejected() throws Exception {
        // A KEY_VALUE schema carrying an unknown kv.encoding.type value must be rejected when it is
        // registered, because KeyValueSchemaInfo.decodeKeyValueEncodingType() fails on it later
        // (issue #28073: the validator never reads the parent schema's kv.encoding.type property).
        SchemaInfo valid = KeyValueSchemaInfo.encodeKeyValueSchemaInfo("KeyValue",
            Schema.STRING.getSchemaInfo(), Schema.BYTES.getSchemaInfo(), KeyValueEncodingType.INLINE);
        Map<String, String> properties = new HashMap<>(valid.getProperties());
        properties.put("kv.encoding.type", "FOO");
        SchemaData data = SchemaData.fromSchemaInfo(SchemaInfoImpl.builder()
            .name(valid.getName())
            .type(valid.getType())
            .schema(valid.getSchema())
            .properties(properties)
            .build());

        // Sanity: the same stored schema makes the downstream decode throw, as the issue describes.
        try {
            KeyValueSchemaInfo.decodeKeyValueEncodingType(data.toSchemaInfo());
            Assert.fail("Expected IllegalArgumentException when decoding kv.encoding.type=FOO");
        } catch (IllegalArgumentException expected) {
            // the downstream decode fails on the invalid value
        }

        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(dataProvider = "structSchemas")
    public void testStructValidatorSuccess(SchemaType type) throws Exception {
        Schema<Foo> schema = Schema.AVRO(Foo.class);
        SchemaData data = SchemaData.builder()
            .type(type)
            .data(schema.getSchemaInfo().getSchema())
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test(dataProvider = "structSchemas", expectedExceptions = InvalidSchemaDataException.class)
    public void testStructValidatorInvalid(SchemaType type) throws Exception {
        SchemaData data = SchemaData.builder()
            .type(type)
            .data("bad-schema".getBytes(UTF_8))
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

    @Test
    public void testJsonSchemaTypeWithJsonSchemaData() throws Exception {
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(
                mapper.writeValueAsBytes(
                    new JsonSchemaGenerator(mapper)
                    .generateSchema(Foo.class)))
            .build();
        SchemaDataValidator.validateSchemaData(data);
    }

}
