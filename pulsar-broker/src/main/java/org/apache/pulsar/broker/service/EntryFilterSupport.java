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
package org.apache.pulsar.broker.service;

import java.util.Collections;
import java.util.List;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.common.api.proto.MessageMetadata;

public class EntryFilterSupport {

    // entryFilterNames is dynamic, so the filters are re-resolved by refreshEntryFilters() while the dispatcher
    // is in use.
    protected volatile List<EntryFilter> entryFilters;
    protected volatile boolean hasFilter;
    protected final FilterContext filterContext;
    protected final Subscription subscription;
    // Serializes the refreshes. It is not the dispatcher monitor, so a refresh does not wait for a dispatch batch.
    private final Object refreshLock = new Object();

    public EntryFilterSupport(Subscription subscription) {
        this.subscription = subscription;
        this.filterContext = isFilteringEnabled() ? new FilterContext() : FilterContext.FILTER_CONTEXT_DISABLED;
        refreshEntryFilters();
    }

    private boolean isFilteringEnabled() {
        return subscription != null && subscription.getTopic() != null && !subscription.getTopic().isSystemTopic();
    }

    /**
     * Resolve the entry filters of the subscription again, so that a change of the broker entry filters, of the entry
     * filters of the topic, or of the dynamic {@code allowOverrideEntryFilters} configuration applies to a
     * subscription that already exists. The refreshes are serialized by a private lock so that concurrent refreshes
     * cannot publish an older resolution after a newer one.
     */
    public final void refreshEntryFilters() {
        synchronized (refreshLock) {
            final List<EntryFilter> resolved = resolveEntryFilters();
            this.entryFilters = resolved;
            this.hasFilter = CollectionUtils.isNotEmpty(resolved);
        }
    }

    private List<EntryFilter> resolveEntryFilters() {
        if (!isFilteringEnabled()) {
            return Collections.emptyList();
        }
        final BrokerService brokerService = subscription.getTopic().getBrokerService();
        final boolean allowOverrideEntryFilters = brokerService
                .pulsar().getConfiguration().isAllowOverrideEntryFilters();
        if (allowOverrideEntryFilters) {
            List<EntryFilter> topicEntryFilters = subscription.getTopic().getEntryFilters();
            if (topicEntryFilters != null && !topicEntryFilters.isEmpty()) {
                return topicEntryFilters;
            }
        }
        return brokerService.getEntryFilterProvider().getBrokerEntryFilters();
    }

    public EntryFilter.FilterResult runFiltersForEntry(Entry entry, MessageMetadata msgMetadata,
                                                       Consumer consumer) {
        return runFiltersForEntry(filterContext, entry, msgMetadata, consumer);
    }

    /**
     * Run the given filters, for callers that took one snapshot of {@link #entryFilters} for a batch of entries and
     * must not see the filters change in the middle of it.
     */
    protected EntryFilter.FilterResult runFiltersForEntry(List<EntryFilter> filters, Entry entry,
                                                          MessageMetadata msgMetadata, Consumer consumer) {
        if (filters.isEmpty()) {
            return EntryFilter.FilterResult.ACCEPT;
        }
        fillContext(filterContext, msgMetadata, subscription, consumer);
        return getFilterResult(filterContext, entry, filters);
    }

    /**
     * Run the filters with a caller-owned context, for callers outside the dispatch thread
     * (e.g. backlog analysis), which must not reuse the dispatcher's {@link #filterContext}.
     */
    public EntryFilter.FilterResult runFiltersForEntry(FilterContext context, Entry entry,
                                                       MessageMetadata msgMetadata, Consumer consumer) {
        final List<EntryFilter> filters = entryFilters;
        if (filters.isEmpty()) {
            return EntryFilter.FilterResult.ACCEPT;
        }
        AbstractTopic topic = acquireEntryFilterBatch();
        try {
            fillContext(context, msgMetadata, subscription, consumer);
            return getFilterResult(context, entry, filters);
        } finally {
            if (topic != null) {
                topic.releaseEntryFilterBatch();
            }
        }
    }

    protected AbstractTopic acquireEntryFilterBatch() {
        if (subscription.getTopic() instanceof AbstractTopic topic) {
            topic.acquireEntryFilterBatch();
            return topic;
        }
        return null;
    }

    private void fillContext(FilterContext context, MessageMetadata msgMetadata,
                             Subscription subscription, Consumer consumer) {
        context.reset();
        context.setMsgMetadata(msgMetadata);
        context.setSubscription(subscription);
        context.setConsumer(consumer);
    }


    private static EntryFilter.FilterResult getFilterResult(FilterContext filterContext, Entry entry,
                                                            List<EntryFilter> entryFilters) {
        for (EntryFilter entryFilter : entryFilters) {
            EntryFilter.FilterResult filterResult =
                    entryFilter.filterEntry(entry, filterContext);
            if (filterResult == null) {
                filterResult = EntryFilter.FilterResult.ACCEPT;
            }
            if (filterResult != EntryFilter.FilterResult.ACCEPT) {
                return filterResult;
            }
        }
        return EntryFilter.FilterResult.ACCEPT;
    }
}
