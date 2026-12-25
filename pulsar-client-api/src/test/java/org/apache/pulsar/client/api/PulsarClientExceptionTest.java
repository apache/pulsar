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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.concurrent.ExecutionException;
import org.apache.pulsar.client.api.PulsarClientException.FailedFeatureCheck;
import org.apache.pulsar.client.api.PulsarClientException.FeatureNotSupportedException;
import org.apache.pulsar.client.api.PulsarClientException.NotSupportedException;
import org.testng.annotations.Test;

public class PulsarClientExceptionTest {

    @Test
    public void testWrapPreservesFailedFeatureCheck() {
        FailedFeatureCheck feature = FailedFeatureCheck.SupportsScalableTopics;
        FeatureNotSupportedException error = new FeatureNotSupportedException("unsupported", feature);

        assertThat(PulsarClientException.wrap(error, "lookup"))
                .hasMessage("lookup\nunsupported")
                .isInstanceOfSatisfying(FeatureNotSupportedException.class,
                        wrapped -> assertThat(wrapped.getFailedFeatureCheck()).isEqualTo(feature));
    }

    @Test
    public void testUnwrapPreservesFailedFeatureCheck() {
        FailedFeatureCheck feature = FailedFeatureCheck.SupportsGetPartitionedMetadataWithoutAutoCreation;
        FeatureNotSupportedException error = new FeatureNotSupportedException("unsupported", feature);

        assertThat(PulsarClientException.unwrap(new ExecutionException(error)))
                .hasMessage("unsupported")
                .isInstanceOfSatisfying(FeatureNotSupportedException.class,
                        unwrapped -> assertThat(unwrapped.getFailedFeatureCheck()).isEqualTo(feature));
    }

    @Test
    public void testPlainNotSupportedExceptionKeepsItsType() {
        NotSupportedException error = new NotSupportedException("unsupported");

        assertThat(PulsarClientException.wrap(error, "lookup")).isExactlyInstanceOf(NotSupportedException.class);
        assertThat(PulsarClientException.unwrap(new ExecutionException(error)))
                .isExactlyInstanceOf(NotSupportedException.class);
    }
}
