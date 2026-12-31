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
package org.apache.pulsar.broker.service.scalable;

import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import org.apache.pulsar.broker.service.TransportCnx;

/** Mocks of a consumer's connection. */
final class TransportCnxMocks {
    private TransportCnxMocks() {
    }

    /** A connection that is open: the coordinator doesn't attach a consumer to one that isn't. */
    static TransportCnx openCnx() {
        TransportCnx cnx = mock(TransportCnx.class);
        lenient().when(cnx.isActive()).thenReturn(true);
        return cnx;
    }
}
