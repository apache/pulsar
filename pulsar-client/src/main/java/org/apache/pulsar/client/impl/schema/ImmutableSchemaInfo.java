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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.common.protocol.schema.SchemaHash;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;

/**
 * A {@link SchemaInfoImpl} that can't be changed, for the built-in schemas whose instances are shared by all users.
 * It is equal to a {@link SchemaInfoImpl} with the same values.
 */
final class ImmutableSchemaInfo extends SchemaInfoImpl {

    private static final byte[] EMPTY_SCHEMA = new byte[0];

    private ImmutableSchemaInfo(String name, byte[] schema, SchemaType type, long timestamp,
                                Map<String, String> properties) {
        super(name, schema, type, timestamp, properties);
    }

    /**
     * Create the schema info of a schema without schema data and properties.
     */
    static SchemaInfo of(String name, SchemaType type) {
        return new ImmutableSchemaInfo(name, EMPTY_SCHEMA, type, 0, Collections.emptyMap());
    }

    static SchemaInfo copyOf(SchemaInfo schemaInfo) {
        return new ImmutableSchemaInfo(schemaInfo.getName(), schemaInfo.getSchema().clone(), schemaInfo.getType(),
                schemaInfo.getTimestamp(), Collections.unmodifiableMap(new HashMap<>(schemaInfo.getProperties())));
    }

    @Override
    public byte[] getSchema() {
        byte[] schema = super.getSchema();
        return schema.length == 0 ? schema : schema.clone();
    }

    @Override
    public SchemaInfoImpl setName(String name) {
        throw unsupported();
    }

    @Override
    public SchemaInfoImpl setSchema(byte[] schema) {
        throw unsupported();
    }

    @Override
    public SchemaInfoImpl setType(SchemaType type) {
        throw unsupported();
    }

    @Override
    public SchemaInfoImpl setTimestamp(long timestamp) {
        throw unsupported();
    }

    @Override
    public SchemaInfoImpl setProperties(Map<String, String> properties) {
        throw unsupported();
    }

    @Override
    public SchemaInfoImpl setSchemaHash(SchemaHash schemaHash) {
        throw unsupported();
    }

    private UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException("The schema info of the built-in schema " + getName()
                + " is shared and can't be changed");
    }
}
