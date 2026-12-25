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
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.module.jsonSchema.JsonSchema;
import com.fasterxml.jackson.module.jsonSchema.JsonSchemaGenerator;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.NameValidator;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.broker.service.schema.proto.DataRecordOuterClass;
import org.apache.pulsar.broker.service.schema.validator.StructSchemaDataValidator.CompatibleNameValidator;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.client.impl.schema.ProtobufSchema;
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

    @SuppressWarnings("deprecation")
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
        ObjectReader reader = ObjectMapperFactory.getMapper().reader().forType(JsonSchema.class);
        try {
            org.apache.avro.Schema.Parser avroSchemaParser = new org.apache.avro.Schema.Parser();
            avroSchemaParser.setValidateDefaults(false);
            org.apache.avro.Schema schema = avroSchemaParser.parse(new String(data.getData(), UTF_8));
        } catch (Exception e) {
            try {
                reader.readValue(data.getData());
            } catch (Exception ioe) {
                throw new InvalidSchemaDataException("Invalid schema definition data for "
                        + data.getType() + " schema", ioe);
            }
        }
    }

    // PIP-464: Strict Avro validation tests for SchemaType.JSON

    @Test
    public void testJsonSchemaWithAvroFormatAcceptedRegardlessOfConfig() throws Exception {
        // Valid Avro schema should be accepted whether legacy format is allowed or not
        Schema<Foo> schema = Schema.AVRO(Foo.class);
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(schema.getSchemaInfo().getSchema())
            .build();
        // Strict mode (default)
        SchemaDataValidator.validateSchemaData(data, false);
        // Legacy mode
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testJsonSchemaWithJacksonFormatRejectedByDefault() throws Exception {
        // Jackson JsonSchema format should be rejected when allowLegacyJacksonFormat=false (default)
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(mapper.writeValueAsBytes(new JsonSchemaGenerator(mapper).generateSchema(Foo.class)))
            .build();
        SchemaDataValidator.validateSchemaData(data, false);
    }

    @Test
    public void testJsonSchemaWithJacksonFormatAcceptedWhenLegacyEnabled() throws Exception {
        // Jackson JsonSchema format should be accepted when allowLegacyJacksonFormat=true
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(mapper.writeValueAsBytes(new JsonSchemaGenerator(mapper).generateSchema(Foo.class)))
            .build();
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testJsonSchemaWithJsonSchemaDraftRejectedByDefault() throws Exception {
        // JSON Schema Draft 2020-12 format (the problematic case from non-Java clients)
        // should be rejected when allowLegacyJacksonFormat=false
        String jsonSchemaDraft = "{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\","
                + "\"type\":\"object\",\"properties\":{\"field\":{\"type\":\"integer\"}}}";
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(jsonSchemaDraft.getBytes(UTF_8))
            .build();
        SchemaDataValidator.validateSchemaData(data, false);
    }

    @Test
    public void testJsonSchemaWithJsonSchemaDraftAcceptedWhenLegacyEnabled() throws Exception {
        // JSON Schema Draft format should be accepted when allowLegacyJacksonFormat=true
        // (this is the problematic behavior we're fixing by default)
        String jsonSchemaDraft = "{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\","
                + "\"type\":\"object\",\"properties\":{\"field\":{\"type\":\"integer\"}}}";
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(jsonSchemaDraft.getBytes(UTF_8))
            .build();
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testJsonSchemaWithArbitraryJsonRejectedInBothModes() throws Exception {
        // Arbitrary JSON that is neither Avro nor Jackson JsonSchema should be rejected
        String arbitraryJson = "{\"foo\":\"bar\",\"baz\":123}";
        SchemaData data = SchemaData.builder()
            .type(SchemaType.JSON)
            .data(arbitraryJson.getBytes(UTF_8))
            .build();
        // Even in legacy mode, this should fail (Jackson JsonSchema parsing rejects it)
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test
    public void testAvroSchemaTypeUnaffectedByLegacyFlag() throws Exception {
        // The legacy flag should only affect SchemaType.JSON, not AVRO
        Schema<Foo> schema = Schema.AVRO(Foo.class);
        SchemaData data = SchemaData.builder()
            .type(SchemaType.AVRO)
            .data(schema.getSchemaInfo().getSchema())
            .build();
        SchemaDataValidator.validateSchemaData(data, false);
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test(expectedExceptions = InvalidSchemaDataException.class)
    public void testAvroSchemaTypeWithJacksonFormatRejectedRegardlessOfFlag() throws Exception {
        // Jackson format for SchemaType.AVRO should always be rejected (flag only applies to JSON)
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        SchemaData data = SchemaData.builder()
            .type(SchemaType.AVRO)
            .data(mapper.writeValueAsBytes(new JsonSchemaGenerator(mapper).generateSchema(Foo.class)))
            .build();
        SchemaDataValidator.validateSchemaData(data, true);
    }

    @Test
    public void testCompatibleNameValidatorValidNames() {
        CompatibleNameValidator validator = new CompatibleNameValidator();

        String[] validNames = {
            "validName",
            "ValidName",
            "valid_name",
            "valid$name",
            "_validName",
            "$validName",
            "name123",
            "Name_123$",
            "a",
            "A",
            "_",
            "$",
            "validNameWithMultiple$ymbols_and_numbers123"
        };

        for (String name : validNames) {
            NameValidator.Result result = validator.validate(name);
            Assert.assertTrue(result.isOK(),
                "Expected validation to pass for name: '" + name + "', but got error: " + result.getErrors());
        }
    }

    @Test
    public void testCompatibleNameValidatorInvalidNames() {
        CompatibleNameValidator validator = new CompatibleNameValidator();

        String[] invalidNames = {
            null,
            "",
            "123name",
            "1name",
            "name-with-dash",
            "name with space",
            "name.with.dot",
            "name@symbol",
            "name#hash",
            "name%percent",
            "name&ampersand",
            "name*asterisk",
            "name(parentheses)",
            "name+plus",
            "name=equals",
            "name[brackets]",
            "name{braces}",
            "name|pipe",
            "name\\backslash",
            "name:colon",
            "name;semicolon",
            "name\"quote",
            "name'apostrophe",
            "name<greater>",
            "name,comma",
            "name?question",
            "name!exclamation",
            "name`backtick",
            "name~tilde",
            "name^caret"
        };

        for (String name : invalidNames) {
            NameValidator.Result result = validator.validate(name);
            Assert.assertFalse(result.isOK(), "Expected validation to fail for name: '" + name + "'");
        }
    }

    @Test
    public void testCompatibleNameValidatorSpecificErrorMessages() throws Exception {
        CompatibleNameValidator validator = new CompatibleNameValidator();

        NameValidator.Result nullResult = validator.validate(null);
        Assert.assertFalse(nullResult.isOK());
        Assert.assertEquals(nullResult.getErrors(), "Null name");

        NameValidator.Result emptyResult = validator.validate("");
        Assert.assertFalse(emptyResult.isOK());
        Assert.assertEquals(emptyResult.getErrors(), "Empty name");

        NameValidator.Result invalidFirstCharResult = validator.validate("123name");
        Assert.assertFalse(invalidFirstCharResult.isOK());
        Assert.assertTrue(invalidFirstCharResult.getErrors().contains("Illegal initial character"));

        NameValidator.Result invalidCharResult = validator.validate("name-with-dash");
        Assert.assertFalse(invalidCharResult.isOK());
        Assert.assertTrue(invalidCharResult.getErrors().contains("Illegal character in"));
    }

    @Test
    public void testCompatibleNameValidatorEdgeCases() throws Exception {
        CompatibleNameValidator validator = new CompatibleNameValidator();

        Assert.assertTrue(validator.validate("a").isOK());
        Assert.assertTrue(validator.validate("A").isOK());
        Assert.assertTrue(validator.validate("_").isOK());
        Assert.assertTrue(validator.validate("$").isOK());

        NameValidator.Result longNameResult = validator.validate("a".repeat(1000));
        Assert.assertTrue(longNameResult.isOK());

        NameValidator.Result nameWithOnlyDigits = validator.validate("123");
        Assert.assertFalse(nameWithOnlyDigits.isOK());
        Assert.assertTrue(nameWithOnlyDigits.getErrors().contains("Illegal initial character"));
    }

    @Test
    public void testAvroCompatible() throws InvalidSchemaDataException {
        final ProtobufSchema<DataRecordOuterClass.DataRecord> protobufSchema =
                ProtobufSchema.of(DataRecordOuterClass.DataRecord.class);
        StructSchemaDataValidator.of().validate(SchemaData.fromSchemaInfo(protobufSchema.getSchemaInfo()));
    }

    // Avro 1.12.2 rejects named type references written as {"type": "name"} (AVRO-4176); such schemas were
    // accepted before and must still be accepted

    @DataProvider(name = "legacyNamedTypeReferenceSchemas")
    public Object[][] legacyNamedTypeReferenceSchemas() {
        String colorEnum = "{\"type\":\"enum\",\"name\":\"Color\",\"namespace\":\"org.example.shapes\","
                + "\"symbols\":[\"RED\",\"BLUE\"]}";
        String drawing = "{\"type\":\"record\",\"name\":\"Drawing\",\"namespace\":\"org.example.shapes\","
                + "\"fields\":[{\"name\":\"background\",\"type\":" + colorEnum + "},"
                + "{\"name\":\"outline\",\"type\":{\"type\":\"org.example.shapes.Color\"}},"
                + "{\"name\":\"palette\",\"type\":{\"type\":\"array\","
                + "\"items\":{\"type\":\"org.example.shapes.Color\"}}}]}";
        return new Object[][] {
            { SchemaType.AVRO, drawing },
            { SchemaType.JSON, drawing },
        };
    }

    @Test(dataProvider = "legacyNamedTypeReferenceSchemas")
    public void testLegacyNamedTypeReferenceIsAccepted(SchemaType type, String schemaDefinition)
            throws InvalidSchemaDataException {
        SchemaData data = SchemaData.builder()
            .type(type)
            .data(schemaDefinition.getBytes(UTF_8))
            .build();
        SchemaDataValidator.validateSchemaData(data, false);

        org.apache.avro.Schema parsed = StructSchemaDataValidator.parseAvroSchema(schemaDefinition, false);
        Assert.assertEquals(parsed.getField("outline").schema().getFullName(), "org.example.shapes.Color");
        Assert.assertEquals(parsed.getField("palette").schema().getElementType().getFullName(),
                "org.example.shapes.Color");
    }

}
