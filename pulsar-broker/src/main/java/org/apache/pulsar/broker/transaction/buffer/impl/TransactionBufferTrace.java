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

package org.apache.pulsar.broker.transaction.buffer.impl;

import io.netty.buffer.ByteBuf;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.client.api.transaction.TxnID;

final class TransactionBufferTrace {
    private TransactionBufferTrace() {
    }

    /** An existing subclass can override the old append or its protected hooks. Preserve virtual dispatch to them. */
    static boolean usesLegacyAppend(Class<?> provider, Class<?> builtIn) {
        if (provider == builtIn) {
            return false;
        }
        try {
            return provider.getMethod("appendBufferToTxn", TxnID.class, long.class, ByteBuf.class, PublishContext.class)
                    .getDeclaringClass() == builtIn;
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(e);
        }
    }
}
