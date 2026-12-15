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

import io.github.merlimat.slog.Logger;
import org.apache.pulsar.broker.service.schema.KeyValueSchemaCompatibilityCheck;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.schema.KeyValue;

/**
 * A validator to validate the schema data is well formed.
 */
public interface SchemaDataValidator {

    Logger LOGGER = Logger.get(SchemaDataValidator.class);

    /**
     * Validate if the schema data is well formed.
     * Uses strict Avro-only validation for SchemaType.JSON (no legacy Jackson fallback).
     *
     * @param schemaData schema data to validate
     * @throws InvalidSchemaDataException if the schema data is not in a valid form.
     */
    static void validateSchemaData(SchemaData schemaData) throws InvalidSchemaDataException {
        validateSchemaData(schemaData, false);
    }

    /**
     * Validate if the schema data is well formed.
     *
     * @param schemaData schema data to validate
     * @param allowLegacyJacksonFormat if true, allows legacy Jackson JsonSchema format for SchemaType.JSON
     *                                  for backward compatibility with pre-2.1 schemas (PIP-464)
     * @throws InvalidSchemaDataException if the schema data is not in a valid form.
     */
    static void validateSchemaData(SchemaData schemaData,
                                   boolean allowLegacyJacksonFormat) throws InvalidSchemaDataException {
        switch (schemaData.getType()) {
            case AVRO:
            case JSON:
            case PROTOBUF:
                StructSchemaDataValidator.of(allowLegacyJacksonFormat).validate(schemaData);
                break;
            case PROTOBUF_NATIVE:
                ProtobufNativeSchemaDataValidator.of().validate(schemaData);
                break;
            case STRING:
                StringSchemaDataValidator.of().validate(schemaData);
                break;
            case BOOLEAN:
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            case FLOAT:
            case DOUBLE:
            case DATE:
            case TIME:
            case TIMESTAMP:
            case INSTANT:
            case LOCAL_DATE:
            case LOCAL_TIME:
            case LOCAL_DATE_TIME:
                PrimitiveSchemaDataValidator.of().validate(schemaData);
                break;
            case NONE:
            case BYTES:
            case EXTERNAL:
                // `NONE`, `BYTES` and `EXTERNAL` schema is not stored
                break;
            case AUTO:
            case AUTO_CONSUME:
            case AUTO_PUBLISH:
                throw new InvalidSchemaDataException(
                    "Schema " + schemaData.getType() + " is a client-side schema type");
            case KEY_VALUE:
                try {
                    KeyValueSchemaInfo.decodeKeyValueEncodingType(schemaData.toSchemaInfo());
                } catch (IllegalArgumentException e) {
                    throw new InvalidSchemaDataException(
                        "Invalid kv.encoding.type of KEY_VALUE schema: " + e.getMessage(), e);
                }
                KeyValue<SchemaData, SchemaData> kvSchema;
                try {
                    kvSchema = KeyValueSchemaCompatibilityCheck.decodeKeyValueSchemaData(schemaData);
                } catch (RuntimeException e) {
                    // e.g. an unknown sub-schema type or sub-schema properties that are not a JSON object
                    // some decode failures (e.g. BufferUnderflowException) carry no message
                    throw new InvalidSchemaDataException(
                        e.getMessage() != null ? "Invalid KEY_VALUE schema: " + e.getMessage()
                            : "Invalid KEY_VALUE schema", e);
                }
                validateSchemaData(kvSchema.getKey(), allowLegacyJacksonFormat);
                validateSchemaData(kvSchema.getValue(), allowLegacyJacksonFormat);
                break;
            default:
                throw new InvalidSchemaDataException("Unknown schema type : " + schemaData.getType());
        }
    }

    /**
     * Validate a schema data is in a valid form.
     *
     * @param schemaData schema data to validate
     * @throws InvalidSchemaDataException if the schema data is not in a valid form.
     */
    void validate(SchemaData schemaData) throws InvalidSchemaDataException;

}
