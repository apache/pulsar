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
package org.apache.pulsar.broker.intercept;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.intercept.InterceptException;
import org.apache.pulsar.common.protocol.Commands;

/**
 * A collection of broker interceptor.
 */
@CustomLog
public class BrokerInterceptors implements BrokerInterceptor {

    // Interceptors in configured order. An array is used because iterating it does not allocate an iterator,
    // unlike Map.values(), which matters on the per-message hot paths (onMessagePublish, beforeSendMessage, ...).
    private final BrokerInterceptorWithClassLoader[] interceptors;

    public BrokerInterceptors(Map<String, BrokerInterceptorWithClassLoader> interceptors) {
        this.interceptors = interceptors.values().toArray(new BrokerInterceptorWithClassLoader[0]);
        // Producer and Consumer track which created callbacks succeeded in a long bitmask, one bit per interceptor
        if (this.interceptors.length > Long.SIZE) {
            throw new IllegalArgumentException("At most " + Long.SIZE + " broker interceptors are supported, got "
                    + this.interceptors.length);
        }
    }

    /**
     * Load the broker event interceptor for the given <tt>interceptor</tt> list.
     *
     * @param conf the pulsar broker service configuration
     * @return the collection of broker event interceptor
     */
    public static BrokerInterceptor load(ServiceConfiguration conf) throws IOException {
        if (conf.getBrokerInterceptors().isEmpty()) {
            return null;
        }
        BrokerInterceptorDefinitions definitions =
                BrokerInterceptorUtils.searchForInterceptors(conf.getBrokerInterceptorsDirectory(),
                        conf.getNarExtractionDirectory());

        // Use LinkedHashMap as a temporary container to ensure insertion order
        Map<String, BrokerInterceptorWithClassLoader> orderedInterceptorMap = new LinkedHashMap<>();

        conf.getBrokerInterceptors().forEach(interceptorName -> {

            BrokerInterceptorMetadata definition = definitions.interceptors().get(interceptorName);
            if (null == definition) {
                throw new RuntimeException("No broker interceptor is found for name `" + interceptorName
                        + "`. Available broker interceptors are : " + definitions.interceptors());
            }

            BrokerInterceptorWithClassLoader interceptor;
            try {
                interceptor = BrokerInterceptorUtils.load(definition, conf.getNarExtractionDirectory());
                if (interceptor != null) {
                    orderedInterceptorMap.put(interceptorName, interceptor);
                }
                log.info().attr("interceptorName", interceptorName).log("Successfully loaded broker interceptor");
            } catch (IOException e) {
                log.error()
                        .attr("interceptorName", interceptorName)
                        .exception(e)
                        .log("Failed to load the broker interceptor");
                throw new RuntimeException("Failed to load the broker interceptor for name `" + interceptorName + "`");
            }
        });

        if (!orderedInterceptorMap.isEmpty()) {
            return new BrokerInterceptors(orderedInterceptorMap);
        } else {
            return null;
        }
    }

    @Override
    public void onMessagePublish(Producer producer,
                                 ByteBuf headersAndPayload,
                                 Topic.PublishContext publishContext) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.onMessagePublish(producer, headersAndPayload, publishContext);
            }
        }
    }

    @Override
    @SuppressWarnings("deprecation")
    public void beforeSendMessage(Subscription subscription,
                                  Entry entry,
                                  long[] ackSet,
                                  MessageMetadata msgMetadata) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.beforeSendMessage(subscription, entry, ackSet, msgMetadata);
            }
        }
    }

    @Override
    public void beforeSendMessage(Subscription subscription,
                                  Entry entry,
                                  long[] ackSet,
                                  MessageMetadata msgMetadata,
                                  Consumer consumer) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.beforeSendMessage(subscription, entry, ackSet, msgMetadata, consumer);
            }
        }
    }

    @Override
    public void consumerCreated(ServerCnx cnx,
                                 Consumer consumer,
                                 Map<String, String> metadata) {
        if (interceptorsEnabled()) {
            for (int i = 0; i < interceptors.length; i++) {
                try {
                    interceptors[i].consumerCreated(cnx, consumer, metadata);
                    consumer.markBrokerInterceptorCreatedNotified(i);
                } catch (Throwable t) {
                    log.error().exception(t).attr("interceptorIndex", i)
                            .log("Exception occur when intercept consumer created.");
                }
            }
        }
    }

    @Override
    public void consumerClosed(ServerCnx cnx,
                               Consumer consumer,
                               Map<String, String> metadata) {
        if (interceptorsEnabled()) {
            for (int i = 0; i < interceptors.length; i++) {
                if (!consumer.wasBrokerInterceptorCreatedNotified(i)) {
                    continue;
                }
                try {
                    interceptors[i].consumerClosed(cnx, consumer, metadata);
                } catch (Throwable t) {
                    log.error().exception(t).attr("interceptorIndex", i)
                            .log("Exception occur when intercept consumer closed.");
                }
            }
        }
    }

    @Override
    public void producerCreated(ServerCnx cnx, Producer producer,
                                 Map<String, String> metadata){
        if (interceptorsEnabled()) {
            for (int i = 0; i < interceptors.length; i++) {
                try {
                    interceptors[i].producerCreated(cnx, producer, metadata);
                    producer.markBrokerInterceptorCreatedNotified(i);
                } catch (Throwable t) {
                    log.error().exception(t).attr("interceptorIndex", i)
                            .log("Exception occur when intercept producer created.");
                }
            }
        }
    }

    @Override
    public void producerClosed(ServerCnx cnx,
                               Producer producer,
                               Map<String, String> metadata) {
        if (interceptorsEnabled()) {
            for (int i = 0; i < interceptors.length; i++) {
                if (!producer.wasBrokerInterceptorCreatedNotified(i)) {
                    continue;
                }
                try {
                    interceptors[i].producerClosed(cnx, producer, metadata);
                } catch (Throwable t) {
                    log.error().exception(t).attr("interceptorIndex", i)
                            .log("Exception occur when intercept producer closed.");
                }
            }
        }
    }

    @Override
    public void messageProduced(ServerCnx cnx, Producer producer, long startTimeNs, long ledgerId,
                                 long entryId, Topic.PublishContext publishContext) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.messageProduced(cnx, producer, startTimeNs, ledgerId, entryId, publishContext);
            }
        }
    }

    @Override
    public  void messageDispatched(ServerCnx cnx, Consumer consumer, long ledgerId,
                                   long entryId, ByteBuf headersAndPayload) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.messageDispatched(cnx, consumer, ledgerId, entryId, headersAndPayload);
            }
        }
    }

    @Override
    public void messageAcked(ServerCnx cnx, Consumer consumer,
                              CommandAck ackCmd) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.messageAcked(cnx, consumer, ackCmd);
            }
        }
    }

    @Override
    public void txnOpened(long tcId, String txnID) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.txnOpened(tcId, txnID);
            }
        }
    }

    @Override
    public void txnEnded(String txnID, long txnAction) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.txnEnded(txnID, txnAction);
            }
        }
    }

    @Override
    public void onConnectionCreated(ServerCnx cnx) {
        if (interceptorsEnabled()) {
            for (BrokerInterceptorWithClassLoader value : interceptors) {
                value.onConnectionCreated(cnx);
            }
        }
    }

    @Override
    public void onPulsarCommand(BaseCommand command, ServerCnx cnx) throws InterceptException {
        if (interceptors.length > 1 && Commands.isThreadLocalCommand(command)) {
            // A callback can build another command on this thread and overwrite the original command.
            // Detach it once so subsequent interceptors still observe the original fields.
            command = new BaseCommand().copyFrom(command);
        }
        for (BrokerInterceptorWithClassLoader value : interceptors) {
            value.onPulsarCommand(command, cnx);
        }
    }

    @Override
    public void onConnectionClosed(ServerCnx cnx) {
        for (BrokerInterceptorWithClassLoader value : interceptors) {
            value.onConnectionClosed(cnx);
        }
    }

    @Override
    public void onWebserviceRequest(ServletRequest request) throws IOException, ServletException, InterceptException {
        for (BrokerInterceptorWithClassLoader value : interceptors) {
            value.onWebserviceRequest(request);
        }
    }

    @Override
    public void onWebserviceResponse(ServletRequest request, ServletResponse response)
            throws IOException, ServletException {
        for (BrokerInterceptorWithClassLoader value : interceptors) {
            value.onWebserviceResponse(request, response);
        }
    }

    @Override
    public void initialize(PulsarService pulsarService) throws Exception {
        for (BrokerInterceptorWithClassLoader v : interceptors) {
            v.initialize(pulsarService);
        }
    }

    @Override
    public void close() {
        for (BrokerInterceptorWithClassLoader value : interceptors) {
            value.close();
        }
    }

    private boolean interceptorsEnabled() {
        return interceptors.length > 0;
    }

    @VisibleForTesting
    public List<BrokerInterceptorWithClassLoader> getInterceptors() {
        return List.of(interceptors);
    }
}
