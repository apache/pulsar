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
package org.apache.pulsar.broker.admin.v2;

import io.swagger.v3.oas.annotations.Parameter;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Response;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.glassfish.jersey.uri.UriComponent;

/** Path interpretation shared by the scalable-topic and segment v2 resources. */
abstract class ScalableTopicAdminResource extends AdminResource {
    @Parameter(description = "Percent-decode the topic path once on endpoints that historically used its raw "
            + "spelling. Clients requesting this interpretation must exclusively accept "
            + ScalableTopicConstants.ENCODED_TOPIC_JSON + " so an older owner rejects the request.")
    @QueryParam(ScalableTopicConstants.ENCODED_TOPIC_PARAM)
    protected boolean percentDecodeTopic;

    protected String decodeTopic(String encodedTopic) {
        return percentDecodeTopic
                ? UriComponent.decode(encodedTopic, UriComponent.Type.PATH_SEGMENT) : encodedTopic;
    }

    protected CompletableFuture<Void> validateDeleteSpelling(TopicName target) {
        // A legacy client sends the same path for a space and for the literal string "%20".
        // Keep the legacy identity, but refuse to mutate it if the decoded alternative exists.
        String raw = target.getLocalName();
        if (percentDecodeTopic || !raw.contains("%")) {
            return CompletableFuture.completedFuture(null);
        }
        String decoded = UriComponent.decode(raw, UriComponent.Type.PATH_SEGMENT);
        if (decoded.isBlank() || decoded.equals(raw)) {
            return CompletableFuture.completedFuture(null);
        }
        var resources = pulsar().getPulsarResources();
        CompletableFuture<Boolean> exists = target.isSegment()
                ? resources.getTopicResources().persistentTopicExistsFromStore(
                        TopicName.get(TopicDomain.segment.value(), target.getNamespaceObject(),
                                decoded + "/" + target.getSegmentDescriptor()))
                : resources.getScalableTopicResources().getScalableTopicMetadataAsync(
                        TopicName.get(TopicDomain.topic.value(), target.getNamespaceObject(), decoded), true)
                        .thenApply(record -> record.isPresent());
        return exists.thenAccept(found -> {
            if (found) {
                throw new RestException(Response.Status.PRECONDITION_FAILED,
                        "Ambiguous legacy DELETE for " + target + ": the decoded name also exists. "
                                + "Use an upgraded admin client to specify the intended topic.");
            }
        });
    }
}
