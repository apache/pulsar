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
package org.apache.pulsar.broker.resourcegroup;

import static org.apache.pulsar.client.api.CompressionType.LZ4;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsageInfo;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderListener;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;

/**
 * Resource Usage Transport Manager.
 *
 * <P>Module to exchange usage information with other brokers. Implements a task to periodically.
 * <P>publish the usage as well as handlers to process the usage info from other brokers.
 *
 * @see <a href="https://github.com/apache/pulsar/wiki/PIP-82%3A-Tenant-and-namespace-level-rate-limiting">Global-quotas</a>
 *
 */
@CustomLog
public class ResourceUsageTopicTransportManager implements ResourceUsageTransportManager {

    private class ResourceUsageWriterTask implements Runnable, AutoCloseable {
        private final Producer<ByteBuffer> producer;
        private ScheduledFuture<?> resourceUsagePublishTask;
        private long publishIntervalInSecs;

        private Producer<ByteBuffer> createProducer() throws PulsarClientException {
            final int publishDelayMilliSecs = 10;
            final int sendTimeoutSecs = 10;

            return pulsarClient.newProducer(Schema.BYTEBUFFER)
                    .topic(SystemTopicNames.RESOURCE_USAGE_TOPIC.toString())
                    .batchingMaxPublishDelay(publishDelayMilliSecs, TimeUnit.MILLISECONDS)
                    .sendTimeout(sendTimeoutSecs, TimeUnit.SECONDS)
                    .blockIfQueueFull(false)
                    .compressionType(LZ4)
                    .create();
        }

        public ResourceUsageWriterTask() throws PulsarClientException {
            producer = createProducer();
            publishIntervalInSecs = getPublishIntervalInSecs();
            resourceUsagePublishTask = pulsarService.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this),
                    publishIntervalInSecs,
                    publishIntervalInSecs,
                    TimeUnit.SECONDS);
        }

        @Override
        public synchronized void run() {
            if (resourceUsagePublishTask.isCancelled()) {
                return;
            }
            reschedulePublishIfIntervalChanged();
            if (!publisherMap.isEmpty()) {
                ResourceUsageInfo rUsageInfo = new ResourceUsageInfo();
                rUsageInfo.setBroker(pulsarService.getBrokerServiceUrl());

                publisherMap.forEach((key, item) -> item.fillResourceUsage(rUsageInfo.addUsageMap()));

                ByteBuf buf = PulsarByteBufAllocator.DEFAULT.heapBuffer(rUsageInfo.getSerializedSize());
                rUsageInfo.writeTo(buf);

                producer.sendAsync(buf.nioBuffer()).whenComplete((id, ex) -> {
                    if (null != ex) {
                        log.error()
                                .attr("messageId", id)
                                .exception(ex)
                                .log("Resource usage publisher: error sending message");
                    }
                    buf.release();
                });
            }
        }

        // resourceUsageTransportPublishIntervalInSecs is a dynamic config: cancel and re-schedule the publish task
        // if the interval has changed, in the same way as ResourceGroupService does for its periodic tasks.
        private void reschedulePublishIfIntervalChanged() {
            long newIntervalInSecs = pulsarService.getConfig().getResourceUsageTransportPublishIntervalInSecs();
            // An invalid (non-positive) interval cannot be scheduled: keep publishing at the current one.
            if (newIntervalInSecs == publishIntervalInSecs || newIntervalInSecs <= 0) {
                return;
            }
            ScheduledFuture<?> newTask = pulsarService.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this), newIntervalInSecs, newIntervalInSecs, TimeUnit.SECONDS);
            // This method runs inside the task being replaced, so do not interrupt it.
            resourceUsagePublishTask.cancel(false);
            log.info()
                    .attr("from", publishIntervalInSecs)
                    .attr("to", newIntervalInSecs)
                    .log("Resource usage publish interval changed, re-scheduled the publisher");
            resourceUsagePublishTask = newTask;
            publishIntervalInSecs = newIntervalInSecs;
        }

        @Override
        public synchronized void close() throws Exception {
            resourceUsagePublishTask.cancel(true);
            producer.close();
        }
    }

    private class ResourceUsageReader implements ReaderListener<byte[]>, AutoCloseable {
        private final ResourceUsageInfo recdUsageInfo = new ResourceUsageInfo();

        private final Reader<byte[]> consumer;

        public ResourceUsageReader() throws PulsarClientException {
            consumer =  pulsarClient.newReader()
                    .topic(SystemTopicNames.RESOURCE_USAGE_TOPIC.toString())
                    .startMessageId(MessageId.latest)
                    .readerListener(this)
                    .create();
            }

        @Override
        public void close() throws Exception {
            consumer.close();
        }

        @Override
        public void received(Reader<byte[]> reader, Message<byte[]> msg) {
            long publishTime = msg.getPublishTime();
            long currentTime = System.currentTimeMillis();
            long timeDelta = currentTime - publishTime;

            recdUsageInfo.parseFrom(Unpooled.wrappedBuffer(msg.getData()), msg.getData().length);
            if (timeDelta > TimeUnit.SECONDS.toMillis(2 * getPublishIntervalInSecs())) {
                log.error()
                        .attr("broker", recdUsageInfo.getBroker())
                        .attr("publishTime", publishTime)
                        .attr("currentTime", currentTime)
                        .log("Stale resource usage msg from broker");
                return;
            }
            try {
                recdUsageInfo.getUsageMapsList().forEach(ru -> {
                    ResourceUsageConsumer owner = consumerMap.get(ru.getOwner());
                    if (owner != null) {
                        owner.acceptResourceUsage(recdUsageInfo.getBroker(), ru);
                    }
                });

            } catch (IllegalStateException exception) {
                log.error().exception(exception).log("Resource usage reader: Error parsing incoming message");
            } catch (Exception exception) {
                log.error().exception(exception).log("Resource usage reader: Unknown exception while parsing message");
            }
        }

    }
    private final PulsarService pulsarService;
    private final PulsarClient pulsarClient;
    private final ResourceUsageWriterTask pTask;
    private final ResourceUsageReader consumer;
    private final Map<String, ResourceUsagePublisher>
            publisherMap = new ConcurrentHashMap<String, ResourceUsagePublisher>();
    private final Map<String, ResourceUsageConsumer>
            consumerMap = new ConcurrentHashMap<String, ResourceUsageConsumer>();

    private long getPublishIntervalInSecs() {
        // Dynamic overrides stored before validation was added can still be non-positive.
        long intervalInSecs = pulsarService.getConfig().getResourceUsageTransportPublishIntervalInSecs();
        return intervalInSecs > 0 ? intervalInSecs : ServiceConfiguration.DEFAULT_RESOURCE_USAGE_PUBLISH_INTERVAL_SECS;
    }

    private void createTenantAndNamespace() throws PulsarServerException, PulsarAdminException {
        // Create a public tenant and default namespace
        TopicName topicName = SystemTopicNames.RESOURCE_USAGE_TOPIC;

        PulsarAdmin admin = pulsarService.getAdminClient();
        ServiceConfiguration config = pulsarService.getConfig();
        String cluster = config.getClusterName();

        final String tenant = topicName.getTenant();
        final String namespace = topicName.getNamespace();

        List<String> tenantList =  admin.tenants().getTenants();
        if (!tenantList.contains(tenant)) {
            try {
                admin.tenants().createTenant(tenant,
                  new TenantInfoImpl(Sets.newHashSet(config.getSuperUserRoles()), Sets.newHashSet(cluster)));
            } catch (PulsarAdminException ex1) {
                if (!(ex1 instanceof PulsarAdminException.ConflictException)) {
                    log.error()
                            .exceptionMessage(ex1)
                            .attr("tenant", tenant)
                            .log("Unexpected exception when creating tenant");
                    throw ex1;
                }
            }
        }
        List<String> nsList = admin.namespaces().getNamespaces(tenant);
        if (!nsList.contains(namespace)) {
            try {
                admin.namespaces().createNamespace(namespace);
            } catch (PulsarAdminException ex1) {
                if (!(ex1 instanceof PulsarAdminException.ConflictException)) {
                    log.error()
                            .exceptionMessage(ex1)
                            .attr("namespace", namespace)
                            .log("Unexpected exception when creating namespace");
                    throw ex1;
                }
            }
        }
    }

    public ResourceUsageTopicTransportManager(PulsarService pulsarService)
        throws PulsarServerException, PulsarAdminException, PulsarClientException {
        this.pulsarService = pulsarService;
        this.pulsarClient = pulsarService.getClient();

        try {
            createTenantAndNamespace();
            consumer = new ResourceUsageReader();
            pTask = new ResourceUsageWriterTask();
        } catch (Exception ex) {
            log.error().exception(ex).log("Error initializing resource usage transport manager");
            throw ex;
        }
    }

    /*
     * Register a resource owner (resource-group, tenant, namespace, topic etc).
     *
     * @param resource usage publisher
     */
    public void registerResourceUsagePublisher(ResourceUsagePublisher r) {
        publisherMap.put(r.getID(), r);
    }

    /*
     * Unregister a resource owner (resource-group, tenant, namespace, topic etc).
     *
     * @param resource usage publisher
     */
    public void unregisterResourceUsagePublisher(ResourceUsagePublisher r) {
        publisherMap.remove(r.getID());
    }

    /*
     * Register a resource owner (resource-group, tenant, namespace, topic etc).
     *
     * @param resource usage consumer
     */
    public void registerResourceUsageConsumer(ResourceUsageConsumer r) {
        consumerMap.put(r.getID(), r);
    }

    /*
     * Unregister a resource owner (resource-group, tenant, namespace, topic etc).
     *
     * @param resource usage consumer
     */
    public void unregisterResourceUsageConsumer(ResourceUsageConsumer r) {
        consumerMap.remove(r.getID());
    }

    @Override
    public void close() throws Exception {
        try {
            pTask.close();
            consumer.close();
        } catch (Exception ex1) {
            log.error().exception(ex1).log("Error closing producer/consumer for resource-usage topic");
        }
    }
}
