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
package org.apache.pulsar.common.protocol;

import java.util.Map;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandNewTxn;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.KeyValue;

/** Limits advertised on the coordinator connection and enforced only when a transaction is created. */
public record TxnPropertyLimits(int maxProperties, int maxPropertyLength) {

    /** Returns null when the peer does not support transaction properties. */
    public static TxnPropertyLimits from(CommandConnected connected) {
        if (!connected.hasFeatureFlags() || !connected.getFeatureFlags().isSupportsTxnProperties()) {
            return null;
        }
        FeatureFlags flags = connected.getFeatureFlags();
        return new TxnPropertyLimits(flags.getMaxTxnProperties(), flags.getMaxTxnPropertyLength());
    }

    public String validationError(Map<String, String> properties) {
        if (properties.size() > maxProperties) {
            return countError();
        }
        for (var property : properties.entrySet()) {
            String error = validationError(property.getKey(), property.getValue());
            if (error != null) {
                return error;
            }
        }
        return null;
    }

    /** Check the raw entries before conversion to a map so duplicate keys cannot hide invalid entries. */
    public String validationError(CommandNewTxn command) {
        if (command.getPropertiesCount() > maxProperties) {
            return countError();
        }
        for (int i = 0; i < command.getPropertiesCount(); i++) {
            KeyValue property = command.getPropertyAt(i);
            if (!property.hasKey() || !property.hasValue()) {
                return "A transaction property requires both a key and a value";
            }
            String error = validationError(property.getKey(), property.getValue());
            if (error != null) {
                return error;
            }
        }
        return null;
    }

    private String countError() {
        return "Transaction property count exceeds maxTransactionProperties (" + maxProperties + ")";
    }

    private String validationError(String key, String value) {
        if (key.codePointCount(0, key.length()) > maxPropertyLength) {
            return lengthError("key");
        }
        if (value.codePointCount(0, value.length()) > maxPropertyLength) {
            return lengthError("value");
        }
        return null;
    }

    private String lengthError(String field) {
        return "Transaction property " + field + " exceeds maxTransactionPropertyLength (" + maxPropertyLength
                + " Unicode code points)";
    }
}
