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
package org.apache.pulsar.common.policies.data;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import java.util.HashSet;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

public class PersistencePoliciesTest {

    @Test
    public void testPersistencePolicies() {
        PersistencePolicies policy0 = new PersistencePolicies();
        PersistencePolicies policy1 = new PersistencePolicies();
        assertEquals(policy1, policy0);
        assertNotEquals(new OldPolicies(), policy0);
    }

    @Test
    public void testSignedZeroMarkDeleteRate() {
        var positiveZero = new PersistencePolicies(2, 2, 2, 0.0d);
        var negativeZero = new PersistencePolicies(2, 2, 2, -0.0d);
        assertThat(positiveZero).isEqualTo(negativeZero).hasSameHashCodeAs(negativeZero);

        var policies = new HashSet<PersistencePolicies>();
        policies.add(positiveZero);
        assertThat(policies.contains(negativeZero)).isTrue();
    }

    @Test
    public void testStorageClassNameEqualityAfterJsonRoundTrip() throws Exception {
        PersistencePolicies policy = new PersistencePolicies(2, 2, 2, -1, "storage-a");
        var mapper = ObjectMapperFactory.getMapper();
        byte[] json = mapper.writer().writeValueAsBytes(policy);
        PersistencePolicies decoded = mapper.reader().readValue(json, PersistencePolicies.class);

        assertThat(decoded).isEqualTo(policy).hasSameHashCodeAs(policy);
        assertThat(decoded).isNotEqualTo(new PersistencePolicies(2, 2, 2, -1, "storage-b"));
        assertThat(decoded).isNotEqualTo(new PersistencePolicies(2, 2, 2, -1, null));
    }
}
