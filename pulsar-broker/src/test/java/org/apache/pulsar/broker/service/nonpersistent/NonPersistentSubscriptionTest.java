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
package org.apache.pulsar.broker.service.nonpersistent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryFilterSupport;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilter.FilterResult;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NonPersistentSubscriptionTest {

    @Test(timeOut = 30000)
    public void testDispatcherAppliesEntryFilterPolicyChangedDuringCreation() throws Exception {
        try (var pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .configCustomizer(config -> config.setAllowOverrideEntryFilters(true))
                .spyByDefault().build()) {
            // Set up the initial accepting filter and the replacement rejecting filter.
            EntryFilter oldAcceptingFilter = mock(EntryFilter.class);
            EntryFilter newRejectingFilter = mock(EntryFilter.class);
            when(oldAcceptingFilter.filterEntry(any(), any())).thenReturn(FilterResult.ACCEPT);
            when(newRejectingFilter.filterEntry(any(), any())).thenReturn(FilterResult.REJECT);
            var initialTopicPolicies = TopicPolicies.builder().entryFilters(new EntryFilters("accept")).build();
            var updatedTopicPolicies = TopicPolicies.builder().entryFilters(new EntryFilters("reject")).build();
            EntryFilterProvider entryFilterProvider = mock(EntryFilterProvider.class);
            when(entryFilterProvider.loadEntryFiltersForPolicy(initialTopicPolicies.getEntryFilters()))
                    .thenReturn(List.of(oldAcceptingFilter));
            when(entryFilterProvider.loadEntryFiltersForPolicy(updatedTopicPolicies.getEntryFilters()))
                    .thenReturn(List.of(newRejectingFilter));
            var brokerService = pulsarTestContext.getBrokerService();
            doReturn(entryFilterProvider).when(brokerService).getEntryFilterProvider();

            // Apply the initial policy and register the subscription before it has a dispatcher.
            var topic = spy(new NonPersistentTopic("non-persistent://test/ns/filters", brokerService));
            var policyUpdateExecutor = brokerService.getTopicPoliciesNotifyThread(TopicName.get(topic.getName()));
            policyUpdateExecutor.submit(() -> topic.onUpdate(initialTopicPolicies)).get(10, TimeUnit.SECONDS);
            var subscription = new NonPersistentSubscription(topic, "sub", Map.of());
            topic.getSubscriptions().put(subscription.getName(), subscription);

            doAnswer(invocation -> {
                // Read the accepting filter from the topic, but delay returning it to the constructor.
                Object filtersReadDuringConstruction = invocation.callRealMethod();
                assertThat(filtersReadDuringConstruction).isEqualTo(List.of(oldAcceptingFilter));

                // Wait for the policy thread to install the rejecting filter and finish refreshing subscriptions.
                policyUpdateExecutor.submit(() -> topic.onUpdate(updatedTopicPolicies)).get(10, TimeUnit.SECONDS);
                // The dispatcher is still unpublished, so the refresh skipped it.
                assertThat(subscription.getDispatcher()).isNull();

                // Let the constructor finish with the old list it read before the update.
                return filtersReadDuringConstruction;
            })
                    // Mockito repeats the last answer, so use the real getter for the refresh and all later reads.
                    .doCallRealMethod().when(topic).getEntryFilters();

            Consumer firstConsumer = mock(Consumer.class);
            when(firstConsumer.subType()).thenReturn(SubType.Shared);
            subscription.addConsumer(firstConsumer).get(10, TimeUnit.SECONDS);

            // Verify that the first filtering decision uses only the new filter.
            var dispatcher = (EntryFilterSupport) subscription.getDispatcher();
            assertThat(dispatcher.runFiltersForEntry(null, null, firstConsumer)).isEqualTo(FilterResult.REJECT);
            verify(oldAcceptingFilter, never()).filterEntry(any(), any());
            verify(newRejectingFilter).filterEntry(any(), any());
        }
    }
}
