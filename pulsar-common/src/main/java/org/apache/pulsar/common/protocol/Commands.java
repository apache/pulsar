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

import static com.scurrilous.circe.checksum.Crc32cIntChecksum.computeChecksum;
import static com.scurrilous.circe.checksum.Crc32cIntChecksum.resumeChecksum;
import static java.nio.charset.StandardCharsets.UTF_8;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Strings;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;
import lombok.CustomLog;
import lombok.experimental.UtilityClass;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.AuthMethod;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.BaseCommand.Type;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandAck.ValidationError;
import org.apache.pulsar.common.api.proto.CommandAckResponse;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAuthChallenge;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnect;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartitionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscriptionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageIdResponse;
import org.apache.pulsar.common.api.proto.CommandGetSchema;
import org.apache.pulsar.common.api.proto.CommandGetSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespaceResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopic;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse.LookupType;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandNewTxnResponse;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.api.proto.CommandProducer;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.CommandRedeliverUnacknowledgedMessages;
import org.apache.pulsar.common.api.proto.CommandScalableTopicAssignmentUpdate;
import org.apache.pulsar.common.api.proto.CommandScalableTopicSubscribeResponse;
import org.apache.pulsar.common.api.proto.CommandScalableTopicUpdate;
import org.apache.pulsar.common.api.proto.CommandSeek;
import org.apache.pulsar.common.api.proto.CommandSend;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.IntRange;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.Schema;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.api.proto.Subscription;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.Murmur3_32Hash;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.common.util.collections.ConcurrentBitSet;
import org.jspecify.annotations.Nullable;

@UtilityClass
@CustomLog
@SuppressWarnings("checkstyle:JavadocType")
public class Commands {

    // default message size for transfer
    public static final int DEFAULT_MAX_MESSAGE_SIZE = 5 * 1024 * 1024;
    public static final int MESSAGE_SIZE_FRAME_PADDING = 10 * 1024;
    public static final int INVALID_MAX_MESSAGE_SIZE = -1;
    // default limit for the uncompressed size of a message payload
    public static final int DEFAULT_MAX_MESSAGE_UNCOMPRESSED_SIZE = 256 * 1024 * 1024;

    // this present broker version don't have consumerEpoch feature,
    // so client don't need to think about consumerEpoch feature
    public static final long DEFAULT_CONSUMER_EPOCH = -1L;

    // Bound the optional CommandSubscribe consumer instance identity.
    public static final int MAX_CONSUMER_INSTANCE_ID_LENGTH = 36;

    @SuppressWarnings("checkstyle:ConstantName")
    public static final short magicCrc32c = 0x0e01;
    @SuppressWarnings("checkstyle:ConstantName")
    public static final short magicBrokerEntryMetadata = 0x0e02;

    /**
     * Payloads up to this size are copied into a single buffer when broker entry metadata is prepended; larger ones
     * are wrapped in a composite instead. Matches the size below which the BookKeeper client copies entries anyway.
     */
    @VisibleForTesting
    static final int BROKER_ENTRY_METADATA_COPY_THRESHOLD = 16 * 1024;
    private static final int checksumSize = 4;

    @VisibleForTesting
    static final FastThreadLocal<BaseCommand> LOCAL_BASE_COMMAND = new FastThreadLocal<BaseCommand>() {
        @Override
        protected BaseCommand initialValue() throws Exception {
            return new BaseCommand();
        }
    };

    // Return the last ProtocolVersion enum value
    private static final int CURRENT_PROTOCOL_VERSION =
            ProtocolVersion.values()[ProtocolVersion.values().length - 1].getValue();

    private static BaseCommand localCmd(BaseCommand.Type type) {
        return LOCAL_BASE_COMMAND.get()
                .clear()
                .setType(type);
    }

    /**
     * Returns whether the command is the reusable command of the current thread.
     */
    public static boolean isThreadLocalCommand(BaseCommand command) {
        return command != null && command == LOCAL_BASE_COMMAND.getIfExists();
    }

    private static final FastThreadLocal<SingleMessageMetadata> LOCAL_SINGLE_MESSAGE_METADATA = //
            new FastThreadLocal<SingleMessageMetadata>() {
                @Override
                protected SingleMessageMetadata initialValue() throws Exception {
                    return new SingleMessageMetadata();
                }
            };

    private static final FastThreadLocal<MessageMetadata> LOCAL_MESSAGE_METADATA = //
            new FastThreadLocal<MessageMetadata>() {
                @Override
                protected MessageMetadata initialValue() throws Exception {
                    return new MessageMetadata();
                }
            };

    private static final FastThreadLocal<BrokerEntryMetadata> BROKER_ENTRY_METADATA = //
            new FastThreadLocal<BrokerEntryMetadata>() {
                @Override
                protected BrokerEntryMetadata initialValue() throws Exception {
                    return new BrokerEntryMetadata();
                }
            };

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion) {
        return newConnect(authMethodName, authData, getCurrentProtocolVersion(), libVersion, null /* target broker */,
                null /* originalPrincipal */, null /* Client Auth Data */, null /* Client Auth Method */);
    }

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion, String targetBroker) {
        return newConnect(authMethodName, authData, getCurrentProtocolVersion(), libVersion, targetBroker, null, null,
            null);
    }

    public static ByteBuf newConnect(String authMethodName, String authData, String libVersion, String targetBroker,
            String originalPrincipal, String clientAuthData, String clientAuthMethod) {
        return newConnect(authMethodName, authData, getCurrentProtocolVersion(), libVersion, targetBroker,
                originalPrincipal, clientAuthData, clientAuthMethod);
    }

    private static void setFeatureFlags(FeatureFlags flags) {
        flags.setSupportsAuthRefresh(true);
        flags.setSupportsBrokerEntryMetadata(true);
        flags.setSupportsPartialProducer(true);
        flags.setSupportsGetPartitionedMetadataWithoutAutoCreation(true);
        flags.setSupportsReplDedupByLidAndEid(true);
    }

    public static ByteBuf newConnect(String authMethodName, String authData, int protocolVersion, String libVersion,
            String targetBroker, String originalPrincipal, String originalAuthData,
            String originalAuthMethod) {
        BaseCommand cmd = localCmd(Type.CONNECT);
        CommandConnect connect = cmd.setConnect()
                .setClientVersion(libVersion != null ? libVersion : "Pulsar Client")
                .setAuthMethodName(authMethodName);

        if ("ycav1".equals(authMethodName)) {
            // Handle the case of a client that gets updated before the broker and starts sending the string auth method
            // name. An example would be in broker-to-broker replication. We need to make sure the clients are still
            // passing both the enum and the string until all brokers are upgraded.
            connect.setAuthMethod(AuthMethod.AuthMethodYcaV1);
        }

        if (targetBroker != null) {
            // When connecting through a proxy, we need to specify which broker do we want to be proxied through
            connect.setProxyToBrokerUrl(targetBroker);
        }

        if (authData != null) {
            connect.setAuthData(authData.getBytes(UTF_8));
        }

        if (originalPrincipal != null) {
            connect.setOriginalPrincipal(originalPrincipal);
        }

        if (originalAuthData != null) {
            connect.setOriginalAuthData(originalAuthData);
        }

        if (originalAuthMethod != null) {
            connect.setOriginalAuthMethod(originalAuthMethod);
        }
        connect.setProtocolVersion(protocolVersion);

        setFeatureFlags(connect.setFeatureFlags());
        return serializeWithSize(cmd);
    }

    public static ByteBuf newConnect(String authMethodName, AuthData authData, int protocolVersion, String libVersion,
                                     String targetBroker, String originalPrincipal, AuthData originalAuthData,
                                     String originalAuthMethod) {
        return newConnect(authMethodName, authData, protocolVersion, libVersion, targetBroker, originalPrincipal,
                originalAuthData, originalAuthMethod, null, null);
    }

    public static ByteBuf newConnect(String authMethodName, AuthData authData, int protocolVersion, String libVersion,
                                     String targetBroker, String originalPrincipal, AuthData originalAuthData,
                                     String originalAuthMethod, String proxyVersion, FeatureFlags featureFlags) {
        BaseCommand cmd = newConnectWithoutSerialize(authMethodName, authData, protocolVersion, libVersion,
                targetBroker, originalPrincipal, originalAuthData, originalAuthMethod, proxyVersion, featureFlags);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newConnectWithoutSerialize(String authMethodName, AuthData authData,
                                    int protocolVersion, String libVersion,
                                    String targetBroker, String originalPrincipal, AuthData originalAuthData,
                                    String originalAuthMethod, String proxyVersion, FeatureFlags featureFlags) {
        BaseCommand cmd = localCmd(Type.CONNECT);
        CommandConnect connect = cmd.setConnect()
                .setClientVersion(libVersion != null ? libVersion : "Pulsar Client")
                .setAuthMethodName(authMethodName);

        if (proxyVersion != null) {
            connect.setProxyVersion(proxyVersion);
        }

        if (targetBroker != null) {
            // When connecting through a proxy, we need to specify which broker do we want to be proxied through
            connect.setProxyToBrokerUrl(targetBroker);
        }

        if (authData != null) {
            connect.setAuthData(authData.getBytes());
        }

        if (originalPrincipal != null) {
            connect.setOriginalPrincipal(originalPrincipal);
        }

        if (originalAuthData != null) {
            connect.setOriginalAuthData(new String(originalAuthData.getBytes(), UTF_8));
        }

        if (originalAuthMethod != null) {
            connect.setOriginalAuthMethod(originalAuthMethod);
        }
        connect.setProtocolVersion(protocolVersion);
        if (featureFlags != null) {
            connect.setFeatureFlags().copyFrom(featureFlags);
        } else {
            setFeatureFlags(connect.setFeatureFlags());
        }

        return cmd;
    }

    public static ByteBuf newConnected(int clientProtocoVersion, boolean supportsTopicWatchers,
                                       boolean supportsScalableTopics) {
        return newConnected(clientProtocoVersion, INVALID_MAX_MESSAGE_SIZE, supportsTopicWatchers,
                supportsScalableTopics);
    }

    public static BaseCommand newConnectedCommand(int clientProtocolVersion, int maxMessageSize,
                                                  boolean supportsTopicWatchers, boolean supportsScalableTopics) {
        return newConnectedCommand(clientProtocolVersion, maxMessageSize, supportsTopicWatchers,
                supportsScalableTopics, false);
    }

    public static BaseCommand newConnectedCommand(int clientProtocolVersion, int maxMessageSize,
                                                  boolean supportsTopicWatchers, boolean supportsScalableTopics,
                                                  boolean supportsTcMetadataDiscovery) {
        return newConnectedCommand(clientProtocolVersion, maxMessageSize, supportsTopicWatchers,
                supportsScalableTopics, supportsTcMetadataDiscovery, true);
    }

    public static BaseCommand newConnectedCommand(int clientProtocolVersion, int maxMessageSize,
                                                  boolean supportsTopicWatchers, boolean supportsScalableTopics,
                                                  boolean supportsTcMetadataDiscovery,
                                                  boolean supportsAutoProduceBytesWithoutSchema) {
        BaseCommand cmd = localCmd(Type.CONNECTED);
        CommandConnected connected = cmd.setConnected()
                .setServerVersion("Pulsar Server" + PulsarVersion.getVersion());

        if (INVALID_MAX_MESSAGE_SIZE != maxMessageSize) {
            connected.setMaxMessageSize(maxMessageSize);
        }

        // If the broker supports a newer version of the protocol, it will anyway advertise the max version that the
        // client supports, to avoid confusing the client.
        int currentProtocolVersion = getCurrentProtocolVersion();
        int versionToAdvertise = Math.min(currentProtocolVersion, clientProtocolVersion);

        connected.setProtocolVersion(versionToAdvertise);

        connected.setFeatureFlags().setSupportsTopicWatchers(supportsTopicWatchers);
        connected.setFeatureFlags().setSupportsGetPartitionedMetadataWithoutAutoCreation(true);
        connected.setFeatureFlags().setSupportsReplDedupByLidAndEid(true);
        connected.setFeatureFlags().setSupportsTopicWatcherReconcile(supportsTopicWatchers);
        connected.setFeatureFlags().setSupportsScalableTopics(supportsScalableTopics);
        connected.setFeatureFlags().setSupportsTcMetadataDiscovery(supportsTcMetadataDiscovery);
        connected.setFeatureFlags().setSupportsAutoProduceBytesWithoutSchema(supportsAutoProduceBytesWithoutSchema);
        return cmd;
    }

    public static ByteBuf newConnected(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers,
                                       boolean supportsScalableTopics) {
        return serializeWithSize(newConnectedCommand(clientProtocolVersion, maxMessageSize, supportsTopicWatchers,
                supportsScalableTopics));
    }

    public static ByteBuf newConnected(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers,
                                       boolean supportsScalableTopics, boolean supportsTcMetadataDiscovery) {
        return serializeWithSize(newConnectedCommand(clientProtocolVersion, maxMessageSize, supportsTopicWatchers,
                supportsScalableTopics, supportsTcMetadataDiscovery));
    }

    public static ByteBuf newConnected(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers,
                                       boolean supportsScalableTopics, boolean supportsTcMetadataDiscovery,
                                       boolean supportsAutoProduceBytesWithoutSchema) {
        return serializeWithSize(newConnectedCommand(clientProtocolVersion, maxMessageSize, supportsTopicWatchers,
                supportsScalableTopics, supportsTcMetadataDiscovery, supportsAutoProduceBytesWithoutSchema));
    }

    public static ByteBuf newAuthChallenge(String authMethod, AuthData brokerData, int clientProtocolVersion) {
        BaseCommand cmd = localCmd(Type.AUTH_CHALLENGE);
        CommandAuthChallenge challenge = cmd.setAuthChallenge();

        // If the broker supports a newer version of the protocol, it will anyway advertise the max version that the
        // client supports, to avoid confusing the client.
        int currentProtocolVersion = getCurrentProtocolVersion();
        int versionToAdvertise = Math.min(currentProtocolVersion, clientProtocolVersion);

        challenge.setProtocolVersion(versionToAdvertise)
                .setChallenge()
                .setAuthData(brokerData != null ? brokerData.getBytes() : new byte[0])
                .setAuthMethodName(authMethod);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAuthResponse(String authMethod,
                                           AuthData clientData,
                                           int clientProtocolVersion,
                                           String clientVersion) {
        BaseCommand cmd = localCmd(Type.AUTH_RESPONSE);
        cmd.setAuthResponse()
                .setClientVersion(clientVersion != null ? clientVersion : "Pulsar Client")
                .setProtocolVersion(clientProtocolVersion)
                .setResponse()
                .setAuthData(clientData.getBytes())
                .setAuthMethodName(authMethod);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newSuccessCommand(long requestId) {
        BaseCommand cmd = localCmd(Type.SUCCESS);
        cmd.setSuccess()
                .setRequestId(requestId);
        return cmd;
    }

    public static ByteBuf newSuccess(long requestId) {
        return serializeWithSize(newSuccessCommand(requestId));
    }

    public static BaseCommand newProducerSuccessCommand(long requestId, String producerName,
            SchemaVersion schemaVersion) {
        return newProducerSuccessCommand(requestId, producerName, -1, schemaVersion, Optional.empty(), true);
    }

    public static ByteBuf newProducerSuccess(long requestId, String producerName, SchemaVersion schemaVersion) {
        return newProducerSuccess(requestId, producerName, -1, schemaVersion, Optional.empty(), true);
    }

    public static BaseCommand newProducerSuccessCommand(long requestId, String producerName, long lastSequenceId,
            SchemaVersion schemaVersion, Optional<Long> topicEpoch, boolean isProducerReady) {
        BaseCommand cmd = localCmd(Type.PRODUCER_SUCCESS);
        CommandProducerSuccess ps = cmd.setProducerSuccess()
                .setRequestId(requestId)
                .setProducerName(producerName)
                .setLastSequenceId(lastSequenceId)
                .setSchemaVersion(schemaVersion.bytes())
                .setProducerReady(isProducerReady);
        topicEpoch.ifPresent(ps::setTopicEpoch);
        return cmd;
    }

    public static ByteBuf newProducerSuccess(long requestId, String producerName, long lastSequenceId,
            SchemaVersion schemaVersion, Optional<Long> topicEpoch, boolean isProducerReady) {
        return serializeWithSize(newProducerSuccessCommand(requestId, producerName, lastSequenceId, schemaVersion,
                topicEpoch, isProducerReady));
    }

    public static BaseCommand newErrorCommand(long requestId, ServerError serverError, String message) {
        BaseCommand cmd = localCmd(Type.ERROR);
        cmd.setError()
                .setRequestId(requestId)
                .setError(serverError)
                .setMessage(message != null ? message : "");
        return cmd;
    }

    public static ByteBuf newError(long requestId, ServerError serverError, String message) {
        return serializeWithSize(newErrorCommand(requestId, serverError, message));
    }

    public static BaseCommand newSendReceiptCommand(long producerId, long sequenceId, long highestId, long ledgerId,
            long entryId) {
        BaseCommand cmd = localCmd(Type.SEND_RECEIPT);
        cmd.setSendReceipt()
                .setProducerId(producerId)
                .setSequenceId(sequenceId)
                .setHighestSequenceId(highestId)
                .setMessageId()
                .setLedgerId(ledgerId)
                .setEntryId(entryId);
        return cmd;
    }

    public static ByteBuf newSendReceipt(long producerId, long sequenceId, long highestId, long ledgerId,
            long entryId) {
        return serializeWithSize(newSendReceiptCommand(producerId, sequenceId, highestId, ledgerId, entryId));
    }

    public static BaseCommand newSendErrorCommand(long producerId, long sequenceId, ServerError error,
            String errorMsg) {
        BaseCommand cmd = localCmd(Type.SEND_ERROR);
        cmd.setSendError()
                .setProducerId(producerId)
                .setSequenceId(sequenceId)
                .setError(error)
                .setMessage(errorMsg != null ? errorMsg : "");
        return cmd;
    }

    public static ByteBuf newSendError(long producerId, long sequenceId, ServerError error, String errorMsg) {
        return serializeWithSize(newSendErrorCommand(producerId, sequenceId, error, errorMsg));
    }

    public static boolean hasChecksum(ByteBuf buffer) {
        return buffer.getShort(buffer.readerIndex()) == magicCrc32c;
    }

    /**
     * Read the checksum and advance the reader index in the buffer.
     *
     * <p>Note: This method assume the checksum presence was already verified before.
     */
    public static int readChecksum(ByteBuf buffer) {
        buffer.skipBytes(2); //skip magic bytes
        return buffer.readInt();
    }

    public static void skipChecksumIfPresent(ByteBuf buffer) {
        if (hasChecksum(buffer)) {
            buffer.skipBytes(Short.BYTES + Integer.BYTES);
        }
    }

    public static MessageMetadata parseMessageMetadata(ByteBuf buffer) {
        MessageMetadata md = LOCAL_MESSAGE_METADATA.get();
        parseMessageMetadata(buffer, md);
        return md;
    }

    public static void parseMessageMetadata(ByteBuf buffer, MessageMetadata msgMetadata) {
        // initially reader-index may point to start of broker entry metadata :
        // increment reader-index to start_of_headAndPayload to parse metadata
        skipBrokerEntryMetadataIfExist(buffer);
        // initially reader-index may point to start_of_checksum : increment reader-index to start_of_metadata
        // to parse metadata
        skipChecksumIfPresent(buffer);
        int metadataSize = (int) buffer.readUnsignedInt();

        msgMetadata.parseFrom(buffer, metadataSize);
    }

    public static void skipMessageMetadata(ByteBuf buffer) {
        // initially reader-index may point to start_of_checksum : increment reader-index to start_of_metadata to parse
        // metadata
        skipBrokerEntryMetadataIfExist(buffer);
        skipChecksumIfPresent(buffer);
        int metadataSize = (int) buffer.readUnsignedInt();
        buffer.skipBytes(metadataSize);
    }

    /**
     * Gets the entry timestamp from either broker metadata broker timestamp or the message metadata publish time.
     * Prefer using Managed Ledger's Entry's getEntryTimestamp() method over this method.
     * @param headersAndPayloadWithBrokerEntryMetadata headers and payload for the message
     * @return the entry timestamp
     */
    public static long getEntryTimestamp(ByteBuf headersAndPayloadWithBrokerEntryMetadata) {
        // get broker timestamp first if BrokerEntryMetadata is enabled with AppendBrokerTimestampMetadataInterceptor
        return peekBrokerEntryMetadataToLong(headersAndPayloadWithBrokerEntryMetadata, brokerEntryMetadata -> {
            if (brokerEntryMetadata != null && brokerEntryMetadata.hasBrokerTimestamp()) {
                return brokerEntryMetadata.getBrokerTimestamp();
            }
            // otherwise get the publish_time
            return parseMessageMetadata(headersAndPayloadWithBrokerEntryMetadata).getPublishTime();
        });
    }

    public static BaseCommand newMessageCommand(long consumerId, long ledgerId, long entryId, int partition,
            int redeliveryCount, long[] ackSet, long consumerEpoch) {
        BaseCommand cmd = localCmd(Type.MESSAGE);
        CommandMessage msg = cmd.setMessage()
                .setConsumerId(consumerId);
        msg.setMessageId()
                .setLedgerId(ledgerId)
                .setEntryId(entryId)
                .setPartition(partition);

        // consumerEpoch > -1 is useful
        if (consumerEpoch > DEFAULT_CONSUMER_EPOCH) {
            msg.setConsumerEpoch(consumerEpoch);
        }
        if (redeliveryCount > 0) {
            msg.setRedeliveryCount(redeliveryCount);
        }
        if (ackSet != null) {
            for (int i = 0; i < ackSet.length; i++) {
                msg.addAckSet(ackSet[i]);
            }
        }
        return cmd;
    }

    public static ByteBufPair newMessage(long consumerId, long ledgerId, long entryId, int partition,
            int redeliveryCount, ByteBuf metadataAndPayload, long[] ackSet) {
        return serializeCommandMessageWithSize(
                newMessageCommand(consumerId, ledgerId, entryId, partition, redeliveryCount, ackSet,
                        DEFAULT_CONSUMER_EPOCH), metadataAndPayload);
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, int numMessages, ChecksumType checksumType,
                                      long ledgerId, long entryId, MessageMetadata messageMetadata, ByteBuf payload) {
        return newSend(producerId, sequenceId, -1 /* highestSequenceId */, numMessages,
                messageMetadata.hasTxnidLeastBits() ? messageMetadata.getTxnidLeastBits() : -1,
                messageMetadata.hasTxnidMostBits() ? messageMetadata.getTxnidMostBits() : -1,
                checksumType, ledgerId, entryId, messageMetadata, payload);
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, int numMessages, ChecksumType checksumType,
                                      MessageMetadata messageMetadata, ByteBuf payload) {
        return newSend(producerId, sequenceId, -1 /* highestSequenceId */, numMessages,
                messageMetadata.hasTxnidLeastBits() ? messageMetadata.getTxnidLeastBits() : -1,
                messageMetadata.hasTxnidMostBits() ? messageMetadata.getTxnidMostBits() : -1,
                checksumType, -1, -1, messageMetadata, payload);
    }

    public static ByteBufPair newSend(long producerId, long lowestSequenceId, long highestSequenceId, int numMessages,
              ChecksumType checksumType, MessageMetadata messageMetadata, ByteBuf payload) {
        return newSend(producerId, lowestSequenceId, highestSequenceId, numMessages,
                messageMetadata.hasTxnidLeastBits() ? messageMetadata.getTxnidLeastBits() : -1,
                messageMetadata.hasTxnidMostBits() ? messageMetadata.getTxnidMostBits() : -1,
                checksumType, -1, -1, messageMetadata, payload);
    }

    public static ByteBufPair newSend(long producerId, long sequenceId, long highestSequenceId, int numMessages,
                                      long txnIdLeastBits, long txnIdMostBits, ChecksumType checksumType,
                                      long ledgerId, long entryId, MessageMetadata messageData, ByteBuf payload) {
        BaseCommand cmd = localCmd(Type.SEND);
        CommandSend send = cmd.setSend()
                .setProducerId(producerId)
                .setSequenceId(sequenceId);
        if (highestSequenceId >= 0) {
            send.setHighestSequenceId(highestSequenceId);
        }
        if (numMessages > 1) {
            send.setNumMessages(numMessages);
        }
        if (txnIdLeastBits >= 0) {
            send.setTxnidLeastBits(txnIdLeastBits);
        }
        if (txnIdMostBits >= 0) {
            send.setTxnidMostBits(txnIdMostBits);
        }
        if (messageData.hasTotalChunkMsgSize() && messageData.getTotalChunkMsgSize() > 1) {
            send.setIsChunk(true);
        }

        if (messageData.hasMarkerType()) {
            send.setMarker(true);
        }

        if (ledgerId >= 0 && entryId >= 0) {
            send.setMessageId().setLedgerId(ledgerId).setEntryId(entryId);
        }

        return serializeCommandSendWithSize(cmd, checksumType, messageData, payload);
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId,
            SubType subType, int priorityLevel, String consumerName, long resetStartMessageBackInSeconds) {
        return newSubscribe(topic, subscription, consumerId, requestId, subType, priorityLevel, consumerName,
                true /* isDurable */, null /* startMessageId */, Collections.emptyMap(), false,
                false /* isReplicated */, InitialPosition.Earliest, resetStartMessageBackInSeconds, null,
                true /* createTopicIfDoesNotExist */);
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId,
            SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId,
            Map<String, String> metadata, boolean readCompacted, Boolean isReplicated,
            InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec, SchemaInfo schemaInfo,
            boolean createTopicIfDoesNotExist) {
        return newSubscribe(topic, subscription, consumerId, requestId, subType, priorityLevel, consumerName,
                isDurable, startMessageId, metadata, readCompacted, isReplicated, subscriptionInitialPosition,
                startMessageRollbackDurationInSec, schemaInfo, createTopicIfDoesNotExist, null,
                Collections.emptyMap(), DEFAULT_CONSUMER_EPOCH);
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId,
               SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId,
               Map<String, String> metadata, boolean readCompacted, Boolean isReplicated,
               InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec,
               SchemaInfo schemaInfo, boolean createTopicIfDoesNotExist, KeySharedPolicy keySharedPolicy,
               Map<String, String> subscriptionProperties, long consumerEpoch) {
        return newSubscribe(topic, subscription, consumerId, requestId, subType, priorityLevel, consumerName,
                isDurable, startMessageId, metadata, readCompacted, isReplicated, subscriptionInitialPosition,
                startMessageRollbackDurationInSec, schemaInfo, createTopicIfDoesNotExist, keySharedPolicy,
                subscriptionProperties, consumerEpoch, false /* entryBucketDispatch */);
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId,
               SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId,
               Map<String, String> metadata, boolean readCompacted, Boolean isReplicated,
               InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec,
               SchemaInfo schemaInfo, boolean createTopicIfDoesNotExist, KeySharedPolicy keySharedPolicy,
               Map<String, String> subscriptionProperties, long consumerEpoch, boolean entryBucketDispatch) {
        return newSubscribe(topic, subscription, consumerId, requestId, subType, priorityLevel, consumerName,
                isDurable, startMessageId, metadata, readCompacted, isReplicated, subscriptionInitialPosition,
                startMessageRollbackDurationInSec, schemaInfo, createTopicIfDoesNotExist, keySharedPolicy,
                subscriptionProperties, consumerEpoch, entryBucketDispatch, null);
    }

    public static ByteBuf newSubscribe(String topic, String subscription, long consumerId, long requestId,
               SubType subType, int priorityLevel, String consumerName, boolean isDurable, MessageIdData startMessageId,
               Map<String, String> metadata, boolean readCompacted, Boolean isReplicated,
               InitialPosition subscriptionInitialPosition, long startMessageRollbackDurationInSec,
               SchemaInfo schemaInfo, boolean createTopicIfDoesNotExist, KeySharedPolicy keySharedPolicy,
               Map<String, String> subscriptionProperties, long consumerEpoch, boolean entryBucketDispatch,
               String consumerInstanceId) {
        BaseCommand cmd = localCmd(Type.SUBSCRIBE);
        CommandSubscribe subscribe = cmd.setSubscribe()
                .setTopic(topic)
                .setSubscription(subscription)
                .setSubType(subType)
                .setConsumerId(consumerId)
                .setConsumerName(consumerName)
                .setRequestId(requestId)
                .setPriorityLevel(priorityLevel)
                .setDurable(isDurable)
                .setReadCompacted(readCompacted)
                .setInitialPosition(subscriptionInitialPosition)
                .setForceTopicCreation(createTopicIfDoesNotExist)
                .setConsumerEpoch(consumerEpoch);
        if (consumerInstanceId != null) {
            subscribe.setConsumerInstanceId(consumerInstanceId);
        }
        if (isReplicated != null) {
            subscribe.setReplicateSubscriptionState(isReplicated);
        }

        if (subscriptionProperties != null && !subscriptionProperties.isEmpty()) {
            List<KeyValue> keyValues = new ArrayList<>();
            subscriptionProperties.forEach((key, value) -> {
                KeyValue keyValue = new KeyValue();
                keyValue.setKey(key);
                keyValue.setValue(value);
                keyValues.add(keyValue);
            });
            subscribe.addAllSubscriptionProperties(keyValues);
        }

        if (keySharedPolicy != null) {
            KeySharedMeta keySharedMeta = subscribe.setKeySharedMeta();
            keySharedMeta.setAllowOutOfOrderDelivery(keySharedPolicy.isAllowOutOfOrderDelivery());
            keySharedMeta.setKeySharedMode(convertKeySharedMode(keySharedPolicy.getKeySharedMode()));
            if (entryBucketDispatch) {
                keySharedMeta.setEntryBucketDispatch(true);
            }

            if (keySharedPolicy instanceof KeySharedPolicy.KeySharedPolicySticky) {
                List<Range> ranges = ((KeySharedPolicy.KeySharedPolicySticky) keySharedPolicy)
                        .getRanges();
                for (Range range : ranges) {
                    IntRange r = keySharedMeta.addHashRange();
                    r.setStart(range.getStart());
                    r.setEnd(range.getEnd());
                }
            }
        }

        if (startMessageId != null) {
            subscribe.setStartMessageId().copyFrom(startMessageId);
        }
        if (startMessageRollbackDurationInSec > 0) {
            subscribe.setStartMessageRollbackDurationSec(startMessageRollbackDurationInSec);
        }

        if (!metadata.isEmpty()) {
            metadata.entrySet().forEach(e -> subscribe.addMetadata()
                    .setKey(e.getKey())
                    .setValue(e.getValue()));
        }

        if (schemaInfo != null) {
            if (subscribe.hasSchema()) {
                throw new IllegalStateException();
            }

            if (subscribe.setSchema().getPropertiesCount() > 0) {
                throw new IllegalStateException();
            }

            convertSchema(schemaInfo, subscribe.setSchema());
        }

        return serializeWithSize(cmd);
    }

    public static ByteBuf newTcClientConnectRequest(long tcId, long requestId) {
        return newTcClientConnectRequest(tcId, requestId, false);
    }

    public static ByteBuf newTcClientConnectRequest(long tcId, long requestId, boolean scalable) {
        BaseCommand cmd = localCmd(Type.TC_CLIENT_CONNECT_REQUEST);
        cmd.setTcClientConnectRequest().setTcId(tcId).setRequestId(requestId).setScalable(scalable);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newTcClientConnectResponse(long requestId, ServerError error, String message) {
        BaseCommand cmd = localCmd(Type.TC_CLIENT_CONNECT_RESPONSE);

        CommandTcClientConnectResponse response = cmd.setTcClientConnectResponse()
                .setRequestId(requestId);

        if (error != null) {
            response.setError(error);
        }

        if (message != null) {
            response.setMessage(message);
        }

        return cmd;
    }

    private static KeySharedMode convertKeySharedMode(org.apache.pulsar.client.api.KeySharedMode mode) {
        switch (mode) {
        case AUTO_SPLIT: return KeySharedMode.AUTO_SPLIT;
        case STICKY: return KeySharedMode.STICKY;
        default:
            throw new IllegalArgumentException("Unexpected key shared mode: " + mode);
        }
    }

    public static ByteBuf newUnsubscribe(long consumerId, long requestId, boolean force) {
        BaseCommand cmd = localCmd(Type.UNSUBSCRIBE);
        cmd.setUnsubscribe()
                .setConsumerId(consumerId)
                .setRequestId(requestId)
                .setForce(force);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newActiveConsumerChange(long consumerId, boolean isActive) {
        BaseCommand cmd = localCmd(Type.ACTIVE_CONSUMER_CHANGE);
        cmd.setActiveConsumerChange()
                .setConsumerId(consumerId)
                .setIsActive(isActive);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newSeek(long consumerId, long requestId,
                                  long ledgerId, long entryId, long[] ackSet) {
        BaseCommand cmd = localCmd(Type.SEEK);
        CommandSeek seek = cmd.setSeek()
                .setConsumerId(consumerId)
                .setRequestId(requestId);
        MessageIdData messageId = seek.setMessageId()
            .setLedgerId(ledgerId)
            .setEntryId(entryId);
        for (int i = 0; i < ackSet.length; i++) {
            messageId.addAckSet(ackSet[i]);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newSeek(long consumerId, long requestId, long timestamp) {
        BaseCommand cmd = localCmd(Type.SEEK);
        cmd.setSeek()
                .setConsumerId(consumerId)
                .setRequestId(requestId)
                .setMessagePublishTime(timestamp);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newCloseConsumer(
            long consumerId, long requestId, String assignedBrokerUrl, String assignedBrokerUrlTls) {
        BaseCommand cmd = localCmd(Type.CLOSE_CONSUMER);
        CommandCloseConsumer commandCloseConsumer = cmd.setCloseConsumer()
            .setConsumerId(consumerId)
            .setRequestId(requestId);

        if (assignedBrokerUrl != null) {
            commandCloseConsumer.setAssignedBrokerServiceUrl(assignedBrokerUrl);
        }

        if (assignedBrokerUrlTls != null) {
            commandCloseConsumer.setAssignedBrokerServiceUrlTls(assignedBrokerUrlTls);
        }

        return serializeWithSize(cmd);
    }

    public static ByteBuf newReachedEndOfTopic(long consumerId) {
        BaseCommand cmd = localCmd(Type.REACHED_END_OF_TOPIC);
        cmd.setReachedEndOfTopic()
            .setConsumerId(consumerId);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newTopicMigrated(ResourceType type, long resourceId, String brokerUrl, String brokerUrlTls) {
        BaseCommand cmd = localCmd(Type.TOPIC_MIGRATED);
        CommandTopicMigrated migratedCmd = cmd.setTopicMigrated();
        migratedCmd.setResourceType(type).setResourceId(resourceId);
        if (StringUtils.isNotBlank(brokerUrl)) {
            migratedCmd.setBrokerServiceUrl(brokerUrl);
        }
        if (StringUtils.isNotBlank(brokerUrlTls)) {
            migratedCmd.setBrokerServiceUrlTls(brokerUrlTls);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newCloseProducer(
            long producerId, long requestId) {
        return newCloseProducer(producerId, requestId, null, null);
    }

    public static ByteBuf newCloseProducer(
            long producerId, long requestId, String assignedBrokerUrl, String assignedBrokerUrlTls) {
        BaseCommand cmd = localCmd(Type.CLOSE_PRODUCER);
        CommandCloseProducer commandCloseProducer = cmd.setCloseProducer()
                .setProducerId(producerId)
                .setRequestId(requestId);

        if (assignedBrokerUrl != null) {
            commandCloseProducer
                    .setAssignedBrokerServiceUrl(assignedBrokerUrl);
        }

        if (assignedBrokerUrlTls != null){
            commandCloseProducer
                    .setAssignedBrokerServiceUrlTls(assignedBrokerUrlTls);
        }

        return serializeWithSize(cmd);
    }

    @VisibleForTesting
    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName,
                Map<String, String> metadata, boolean isTxnEnabled) {
        return newProducer(topic, producerId, requestId, producerName, false, metadata, isTxnEnabled);
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName,
                boolean encrypted, Map<String, String> metadata, boolean isTxnEnabled) {
        return newProducer(topic, producerId, requestId, producerName, encrypted, metadata, null, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), isTxnEnabled);
    }

    private static Schema.Type getSchemaType(SchemaType type) {
        if (type == SchemaType.AUTO_CONSUME) {
            return Schema.Type.AutoConsume;
        } else if (type.getValue() < 0) {
            return Schema.Type.None;
        } else if (type == SchemaType.EXTERNAL) {
            // This is a special case, SchemaType.EXTERNAL number is not match the Schema.Type.EXTERNAL.
            return Schema.Type.External;
        } else {
            return Schema.Type.valueOf(type.getValue());
        }
    }

    public static SchemaType getSchemaType(Schema.Type type) {
        if (type == Schema.Type.AutoConsume) {
            return SchemaType.AUTO_CONSUME;
        } else if (type.getValue() < 0) {
            // this is unexpected
            return SchemaType.NONE;
        } else if (type == Schema.Type.External) {
            // This is a special case, SchemaType.EXTERNAL number is not match the Schema.Type.EXTERNAL.
            return SchemaType.EXTERNAL;
        } else {
            return SchemaType.valueOf(type.getValue());
        }
    }

    private static void convertSchema(SchemaInfo schemaInfo, Schema schema) {
        schema.setName(schemaInfo.getName())
                .setSchemaData(schemaInfo.getSchema())
                .setType(getSchemaType(schemaInfo.getType()));

        schemaInfo.getProperties().entrySet().stream().forEach(entry -> {
            if (entry.getKey() != null && entry.getValue() != null) {
                schema.addProperty()
                        .setKey(entry.getKey())
                        .setValue(entry.getValue());
            }
        });
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName,
                                      boolean encrypted, Map<String, String> metadata, SchemaInfo schemaInfo,
                                      long epoch, boolean userProvidedProducerName,
                                      ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean isTxnEnabled) {
        return newProducer(topic, producerId, requestId, producerName, encrypted, metadata, schemaInfo, epoch,
                userProvidedProducerName, accessMode, topicEpoch, isTxnEnabled, null);

    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName,
                                      boolean encrypted, Map<String, String> metadata, SchemaInfo schemaInfo,
                                      long epoch, boolean userProvidedProducerName,
                                      ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean isTxnEnabled,
                                      String initialSubscriptionName) {
        return newProducer(topic, producerId, requestId, producerName, encrypted, metadata, schemaInfo, epoch,
                userProvidedProducerName, accessMode, topicEpoch, isTxnEnabled, initialSubscriptionName, false);
    }

    public static ByteBuf newProducer(String topic, long producerId, long requestId, String producerName,
                                      boolean encrypted, Map<String, String> metadata, SchemaInfo schemaInfo,
                                      long epoch, boolean userProvidedProducerName,
                                      ProducerAccessMode accessMode, Optional<Long> topicEpoch, boolean isTxnEnabled,
                                      String initialSubscriptionName, boolean isAutoProduceBytes) {
        BaseCommand cmd = localCmd(Type.PRODUCER);
        CommandProducer producer = cmd.setProducer()
                .setTopic(topic)
                .setProducerId(producerId)
                .setRequestId(requestId)
                .setEpoch(epoch)
                .setUserProvidedProducerName(userProvidedProducerName)
                .setEncrypted(encrypted)
                .setTxnEnabled(isTxnEnabled)
                .setAutoProduceBytes(isAutoProduceBytes)
                .setProducerAccessMode(convertProducerAccessMode(accessMode));
        if (producerName != null) {
            producer.setProducerName(producerName);
        }

        if (!metadata.isEmpty()) {
            metadata.forEach((k, v) -> producer.addMetadata()
                    .setKey(k)
                    .setValue(v));
        }

        if (null != schemaInfo) {
            convertSchema(schemaInfo, producer.setSchema());
        }

        topicEpoch.ifPresent(producer::setTopicEpoch);

        if (!Strings.isNullOrEmpty(initialSubscriptionName)) {
            producer.setInitialSubscriptionName(initialSubscriptionName);
        }

        return serializeWithSize(cmd);
    }

    public static BaseCommand newPartitionMetadataResponseCommand(ServerError error, String errorMsg, long requestId) {
        BaseCommand cmd = localCmd(Type.PARTITIONED_METADATA_RESPONSE);
        CommandPartitionedTopicMetadataResponse response = cmd.setPartitionMetadataResponse()
                .setRequestId(requestId)
                .setError(error)
                .setResponse(CommandPartitionedTopicMetadataResponse.LookupType.Failed);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }

        return cmd;
    }

    public static ByteBuf newPartitionMetadataResponse(ServerError error, String errorMsg, long requestId) {
        return serializeWithSize(newPartitionMetadataResponseCommand(error, errorMsg, requestId));
    }

    public static ByteBuf newPartitionMetadataRequest(String topic, long requestId,
                                                      boolean metadataAutoCreationEnabled) {
        BaseCommand cmd = localCmd(Type.PARTITIONED_METADATA);
        cmd.setPartitionMetadata()
                .setTopic(topic)
                .setRequestId(requestId)
                .setMetadataAutoCreationEnabled(metadataAutoCreationEnabled);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newPartitionMetadataResponseCommand(int partitions, long requestId) {
        BaseCommand cmd = localCmd(Type.PARTITIONED_METADATA_RESPONSE);
        cmd.setPartitionMetadataResponse()
                .setPartitions(partitions)
                .setResponse(CommandPartitionedTopicMetadataResponse.LookupType.Success)
                .setRequestId(requestId);
        return cmd;
    }

    public static ByteBuf newPartitionMetadataResponse(int partitions, long requestId) {
        return serializeWithSize(newPartitionMetadataResponseCommand(partitions, requestId));
    }

    public static ByteBuf newLookup(String topic, boolean authoritative, long requestId) {
        return newLookup(topic, null, authoritative, requestId, null);
    }

    public static ByteBuf newLookup(String topic, String listenerName, boolean authoritative, long requestId,
                                    Map<String, String> properties) {
        BaseCommand cmd = localCmd(Type.LOOKUP);
        CommandLookupTopic lookup = cmd.setLookupTopic()
                .setTopic(topic)
                .setRequestId(requestId)
                .setAuthoritative(authoritative);
        if (StringUtils.isNotBlank(listenerName)) {
            lookup.setAdvertisedListenerName(listenerName);
        }
        if (properties != null) {
            properties.forEach((key, value) -> lookup.addProperty().setKey(key).setValue(value));
        }
        return serializeWithSize(cmd);
    }

    public static BaseCommand newLookupResponseCommand(String brokerServiceUrl, String brokerServiceUrlTls,
        boolean authoritative, LookupType lookupType, long requestId, boolean proxyThroughServiceUrl) {
        BaseCommand cmd = localCmd(Type.LOOKUP_RESPONSE);
        CommandLookupTopicResponse response = cmd.setLookupTopicResponse()
                .setResponse(lookupType)
                .setRequestId(requestId)
                .setAuthoritative(authoritative)
                .setProxyThroughServiceUrl(proxyThroughServiceUrl);
        if (brokerServiceUrl != null) {
            response.setBrokerServiceUrl(brokerServiceUrl);
        }
        if (brokerServiceUrlTls != null) {
            response.setBrokerServiceUrlTls(brokerServiceUrlTls);
        }

        return cmd;
    }

    public static ByteBuf newLookupResponse(String brokerServiceUrl, String brokerServiceUrlTls, boolean authoritative,
            LookupType lookupType, long requestId, boolean proxyThroughServiceUrl) {
        return serializeWithSize(newLookupResponseCommand(brokerServiceUrl, brokerServiceUrlTls, authoritative,
                lookupType, requestId, proxyThroughServiceUrl));
    }

    public static BaseCommand newLookupErrorResponseCommand(ServerError error, String errorMsg, long requestId) {
        BaseCommand cmd = localCmd(Type.LOOKUP_RESPONSE);
        CommandLookupTopicResponse response = cmd.setLookupTopicResponse()
                .setRequestId(requestId)
                .setError(error)
                .setResponse(LookupType.Failed);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }

        return cmd;
    }

    public static ByteBuf newLookupErrorResponse(ServerError error, String errorMsg, long requestId) {
        return serializeWithSize(newLookupErrorResponseCommand(error, errorMsg, requestId));
    }

    /**
     * Serialize a transaction ack command for the given entries.
     *
     * @param consumerId consumer identifier
     * @param txnID      transaction ID
     * @param entries    ack entries, each a triple of ledger ID, entry ID and ack set
     * @return the serialized ACK command
     * @deprecated Use {@link #newMultiMessageAck(long, TxnID, List, long)} with the transaction ID as the
     *             second parameter and {@code -1} as the request ID. This overload never sets a request ID,
     *             while a non-negative request ID (including {@code 0}) makes the broker send an
     *             {@code ACK_RESPONSE}. Retained for source compatibility and slated for removal.
     */
    @Deprecated
    public static ByteBuf newMultiTransactionMessageAck(long consumerId, TxnID txnID,
            List<Triple<Long, Long, ConcurrentBitSet>> entries) {
        BaseCommand cmd = newMultiMessageAckCommon(entries);
        cmd.getAck()
                .setConsumerId(consumerId)
                .setAckType(AckType.Individual)
                .setTxnidLeastBits(txnID.getLeastSigBits())
                .setTxnidMostBits(txnID.getMostSigBits());
        return serializeWithSize(cmd);
    }

    private static BaseCommand newMultiMessageAckCommon(List<Triple<Long, Long, ConcurrentBitSet>> entries) {
        BaseCommand cmd = localCmd(Type.ACK);
        CommandAck ack = cmd.setAck();
        int entriesCount = entries.size();
        for (int i = 0; i < entriesCount; i++) {
            long ledgerId = entries.get(i).getLeft();
            long entryId = entries.get(i).getMiddle();
            ConcurrentBitSet bitSet = entries.get(i).getRight();
            MessageIdData msgId = ack.addMessageId()
                    .setLedgerId(ledgerId)
                    .setEntryId(entryId);
            if (bitSet != null) {
                long[] ackSet = bitSet.toLongArray();
                for (int j = 0; j < ackSet.length; j++) {
                    msgId.addAckSet(ackSet[j]);
                }
            }
        }

        return cmd;
    }

    /**
     * Serialize an ack command for the given entries, without a transaction ID.
     *
     * @param consumerId consumer identifier
     * @param entries    ack entries, each a triple of ledger ID, entry ID and ack set
     * @param requestId  request ID, or any negative value to omit it
     * @return the serialized ACK command
     * @deprecated Use {@link #newMultiMessageAck(long, TxnID, List, long)}. Because that overload also
     *             takes a {@code TxnID}, the call must disambiguate the transaction ID, for example with an
     *             explicit cast: {@code newMultiMessageAck(consumerId, (TxnID) null, entries, requestId)}.
     *             Retained for source compatibility and slated for removal.
     */
    @Deprecated
    public static ByteBuf newMultiMessageAck(long consumerId,
                                             List<Triple<Long, Long, ConcurrentBitSet>> entries,
                                             long requestId) {
        BaseCommand cmd = newMultiMessageAckCommon(entries);
        cmd.getAck()
                .setConsumerId(consumerId)
                .setAckType(AckType.Individual);
            if (requestId >= 0) {
                cmd.getAck().setRequestId(requestId);
            }
        return serializeWithSize(cmd);
    }

    /**
     * Serialize existing message IDs without allocating a tuple and boxed coordinates for each acknowledgement.
     * Individual IDs are written first, followed by batch-index IDs with their supplied acknowledgement masks.
     * Both lists and the masks are read synchronously and are not retained by the returned command.
     *
     * @param consumerId    consumer identifier
     * @param individualAcks individual IDs to acknowledge
     * @param batchIndexAcks batch-index IDs and their acknowledgement masks
     * @param requestId     request ID, or any negative value to omit it
     * @return the serialized ACK command
     */
    public static ByteBuf newMultiMessageAck(long consumerId,
                                            List<? extends MessageIdAdv> individualAcks,
                                            List<? extends Map.Entry<? extends MessageIdAdv, ConcurrentBitSet>>
                                                    batchIndexAcks,
                                            long requestId) {
        BaseCommand cmd = localCmd(Type.ACK);
        CommandAck ack = cmd.setAck()
                .setConsumerId(consumerId)
                .setAckType(AckType.Individual);
        for (int i = 0; i < individualAcks.size(); i++) {
            MessageIdAdv id = individualAcks.get(i);
            ack.addMessageId().setLedgerId(id.getLedgerId()).setEntryId(id.getEntryId());
        }
        for (int i = 0; i < batchIndexAcks.size(); i++) {
            Map.Entry<? extends MessageIdAdv, ConcurrentBitSet> entry = batchIndexAcks.get(i);
            MessageIdAdv id = entry.getKey();
            MessageIdData msgId = ack.addMessageId().setLedgerId(id.getLedgerId()).setEntryId(id.getEntryId());
            ConcurrentBitSet bitSet = entry.getValue();
            if (bitSet != null) {
                long[] ackSet = bitSet.toLongArray();
                for (int j = 0; j < ackSet.length; j++) {
                    msgId.addAckSet(ackSet[j]);
                }
            }
        }
        if (requestId >= 0) {
            ack.setRequestId(requestId);
        }
        return serializeWithSize(cmd);
    }

    /**
     * Create the ack command for the given entries, optionally as part of a transaction.
     * <p>
     * The transaction ID is optional: pass null when the consumer is not acknowledging messages as part of a
     * transaction. Pass any negative value for {@code requestId} to omit the request ID from the command;
     * a non-negative request ID (including {@code 0}) makes the broker send an {@code ACK_RESPONSE}.
     * <p>
     * Note that because this overload also takes a {@code TxnID}, a call with a null transaction ID must
     * disambiguate it with an explicit cast, for example
     * {@code newMultiMessageAck(consumerId, (TxnID) null, entries, requestId)}.
     *
     * @param consumerId consumer identifier
     * @param txnID      transaction ID, or null when not in a transaction
     * @param entries    ack entries, each a triple of ledger ID, entry ID and ack set
     * @param requestId  request ID, or any negative value to omit it
     * @return the serialized ACK command
     */
    public static ByteBuf newMultiMessageAck(long consumerId, @Nullable TxnID txnID,
                                             List<Triple<Long, Long, ConcurrentBitSet>> entries,
                                             long requestId) {
        BaseCommand cmd = newMultiMessageAckCommon(entries);
        cmd.getAck()
                .setConsumerId(consumerId)
                .setAckType(AckType.Individual);
        if (txnID != null) {
            cmd.getAck()
                    .setTxnidLeastBits(txnID.getLeastSigBits())
                    .setTxnidMostBits(txnID.getMostSigBits());
        }
        if (requestId >= 0) {
            cmd.getAck().setRequestId(requestId);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType,
                                 ValidationError validationError, Map<String, Long> properties, long requestId) {
        return newAck(consumerId, ledgerId, entryId, ackSet, ackType, validationError,
                properties, -1L, -1L, requestId, -1);
    }

    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType,
                                 ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits,
                                 long txnIdMostBits, long requestId, int batchSize) {
        BaseCommand cmd = localCmd(Type.ACK);
        CommandAck ack = cmd.setAck()
                .setConsumerId(consumerId)
                .setAckType(ackType);
        MessageIdData messageIdData = ack.addMessageId()
                .setLedgerId(ledgerId)
                .setEntryId(entryId);
        if (ackSet != null) {
            long[] as = ackSet.toLongArray();
            for (int i = 0; i < as.length; i++) {
                messageIdData.addAckSet(as[i]);
            }
        }

        if (batchSize >= 0) {
            messageIdData.setBatchSize(batchSize);
        }

        return newAck(validationError, properties, txnIdLeastBits, txnIdMostBits, requestId, ack, cmd);
    }

    public static ByteBuf newAck(long consumerId, List<MessageIdData> messageIds, AckType ackType,
                                 ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits,
                                 long txnIdMostBits, long requestId) {
        BaseCommand cmd = localCmd(Type.ACK);
        CommandAck ack = cmd.setAck()
                .setConsumerId(consumerId)
                .setAckType(ackType);
        ack.addAllMessageIds(messageIds);

        return newAck(validationError, properties, txnIdLeastBits, txnIdMostBits, requestId, ack, cmd);
    }

    private static ByteBuf newAck(ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits,
                                  long txnIdMostBits, long requestId, CommandAck ack, BaseCommand cmd) {
        if (validationError != null) {
            ack.setValidationError(validationError);
        }
        if (txnIdMostBits >= 0) {
            ack.setTxnidMostBits(txnIdMostBits);
        }
        if (txnIdLeastBits >= 0) {
            ack.setTxnidLeastBits(txnIdLeastBits);
        }

        if (requestId >= 0) {
            ack.setRequestId(requestId);
        }
        if (!properties.isEmpty()) {
            properties.forEach((k, v) -> {
                ack.addProperty().setKey(k).setValue(v);
            });
        }
        return serializeWithSize(cmd);
    }


    public static ByteBuf newAck(long consumerId, long ledgerId, long entryId, BitSetRecyclable ackSet, AckType ackType,
                                 ValidationError validationError, Map<String, Long> properties, long txnIdLeastBits,
                                 long txnIdMostBits, long requestId) {
        return newAck(consumerId, ledgerId, entryId, ackSet, ackType, validationError,
                properties, txnIdLeastBits, txnIdMostBits, requestId, -1);
    }

    public static ByteBuf newAckResponse(long requestId, ServerError error, String errorMsg, long consumerId) {
        BaseCommand cmd = localCmd(Type.ACK_RESPONSE);
        CommandAckResponse  response = cmd.setAckResponse()
                .setConsumerId(consumerId)
                .setRequestId(requestId);

        if (error != null) {
            response.setError(error);
        }

        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }

        return serializeWithSize(cmd);
    }

    public static ByteBuf newFlow(long consumerId, int messagePermits) {
        BaseCommand cmd = localCmd(Type.FLOW);
        cmd.setFlow()
                .setConsumerId(consumerId)
                .setMessagePermits(messagePermits);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newRedeliverUnacknowledgedMessages(long consumerId, long consumerEpoch) {
        BaseCommand cmd = localCmd(Type.REDELIVER_UNACKNOWLEDGED_MESSAGES);
        cmd.setRedeliverUnacknowledgedMessages()
                .setConsumerId(consumerId)
                .setConsumerEpoch(consumerEpoch);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newRedeliverUnacknowledgedMessages(long consumerId, List<MessageIdData> messageIds) {
        BaseCommand cmd = localCmd(Type.REDELIVER_UNACKNOWLEDGED_MESSAGES);
        CommandRedeliverUnacknowledgedMessages req = cmd.setRedeliverUnacknowledgedMessages()
                .setConsumerId(consumerId);
        messageIds.forEach(msgId -> {
            MessageIdData m = req.addMessageId()
                    .setLedgerId(msgId.getLedgerId())
                    .setEntryId(msgId.getEntryId());
            if (msgId.hasBatchIndex()) {
                m.setBatchIndex(msgId.getBatchIndex());
            }
        });
        return serializeWithSize(cmd);
    }

    public static ByteBuf newConsumerStatsResponse(ServerError serverError, String errMsg, long requestId) {
        return serializeWithSize(newConsumerStatsResponseCommand(serverError, errMsg, requestId));
    }

    public static BaseCommand newConsumerStatsResponseCommand(ServerError serverError, String errMsg, long requestId) {
        BaseCommand cmd = localCmd(Type.CONSUMER_STATS_RESPONSE);
        cmd.setConsumerStatsResponse()
                .setRequestId(requestId)
                .setErrorCode(serverError);
        if (errMsg != null) {
            cmd.getConsumerStatsResponse()
                .setErrorMessage(errMsg);
        }
        return cmd;
    }

    public static ByteBuf newGetTopicsOfNamespaceRequest(String namespace, long requestId, Mode mode,
                                                         String topicsPattern, String topicsHash,
                                                         Map<String, String> properties) {
        BaseCommand cmd = localCmd(Type.GET_TOPICS_OF_NAMESPACE);
        CommandGetTopicsOfNamespace topics = cmd.setGetTopicsOfNamespace();
        topics.setNamespace(namespace);
        topics.setRequestId(requestId);
        topics.setMode(mode);
        if (topicsPattern != null) {
            topics.setTopicsPattern(topicsPattern);
        }
        if (topicsHash != null) {
            topics.setTopicsHash(topicsHash);
        }
        if (properties != null) {
            properties.forEach((key, value) -> topics.addProperty().setKey(key).setValue(value));
        }
        return serializeWithSize(cmd);
    }

    public static BaseCommand newGetTopicsOfNamespaceResponseCommand(List<String> topics, String topicsHash,
                                                                     boolean filtered, boolean changed,
                                                                     long requestId) {
        BaseCommand cmd = new BaseCommand().setType(Type.GET_TOPICS_OF_NAMESPACE_RESPONSE);
        CommandGetTopicsOfNamespaceResponse topicsResponse = cmd.setGetTopicsOfNamespaceResponse();
        topicsResponse.setRequestId(requestId);
        for (int i = 0; i < topics.size(); i++) {
            topicsResponse.addTopic(topics.get(i));
        }
        if (topicsHash != null) {
            topicsResponse.setTopicsHash(topicsHash);
        }
        topicsResponse.setFiltered(filtered);
        topicsResponse.setChanged(changed);
        return cmd;
    }

    private static final ByteBuf cmdPing;

    static {
        BaseCommand cmd = new BaseCommand()
                .setType(Type.PING);
        cmd.setPing();
        ByteBuf serializedCmdPing = serializeWithSize(cmd);
        cmdPing = Unpooled.copiedBuffer(serializedCmdPing);
        serializedCmdPing.release();
    }

    static ByteBuf newPing() {
        return cmdPing.retainedDuplicate();
    }

    private static final ByteBuf cmdPong;

    static {
        BaseCommand cmd = new BaseCommand()
                .setType(Type.PONG);
        cmd.setPong();
        ByteBuf serializedCmdPong = serializeWithSize(cmd);
        cmdPong = Unpooled.copiedBuffer(serializedCmdPong);
        serializedCmdPong.release();
    }

    public static ByteBuf newPong() {
        return cmdPong.retainedDuplicate();
    }

    public static ByteBuf newGetLastMessageId(long consumerId, long requestId) {
        BaseCommand cmd = localCmd(Type.GET_LAST_MESSAGE_ID);
        cmd.setGetLastMessageId()
                .setRequestId(requestId)
                .setConsumerId(consumerId);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newGetLastMessageIdResponse(long requestId,
            long lastMessageLedgerId, long lastMessageEntryId,
            int lastMessagePartitionIdx, int lastMessageBatchIndex,
            long markDeletePositionLedgerId, long markDeletePositionEntryId) {
        BaseCommand cmd = localCmd(Type.GET_LAST_MESSAGE_ID_RESPONSE);
        CommandGetLastMessageIdResponse response = cmd.setGetLastMessageIdResponse()
            .setRequestId(requestId);

        response.setLastMessageId()
            .setLedgerId(lastMessageLedgerId)
            .setEntryId(lastMessageEntryId)
            .setPartition(lastMessagePartitionIdx)
            .setBatchIndex(lastMessageBatchIndex);

        if (markDeletePositionLedgerId >= 0) {
            response.setConsumerMarkDeletePosition()
                    .setLedgerId(markDeletePositionLedgerId)
                    .setEntryId(markDeletePositionEntryId);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newGetSchema(long requestId, String topic, Optional<SchemaVersion> version) {
        BaseCommand cmd = localCmd(Type.GET_SCHEMA);
        CommandGetSchema schema = cmd.setGetSchema()
                .setRequestId(requestId)
                .setTopic(topic);
        version.ifPresent(schemaVersion -> schema.setSchemaVersion(schemaVersion.bytes()));
        return serializeWithSize(cmd);
    }

    public static ByteBuf newGetSchemaResponse(long requestId, CommandGetSchemaResponse response) {
        BaseCommand cmd = localCmd(Type.GET_SCHEMA_RESPONSE);
        cmd.setGetSchemaResponse()
            .copyFrom(response)
            .setRequestId(requestId);

        return serializeWithSize(cmd);
    }

    public static BaseCommand newGetSchemaResponseCommand(long requestId,
            SchemaInfo schemaInfo, SchemaVersion version) {
        BaseCommand cmd = localCmd(Type.GET_SCHEMA_RESPONSE);
        Schema schema = cmd.setGetSchemaResponse()
                .setRequestId(requestId)
                .setSchemaVersion(version.bytes())
                .setSchema();
        convertSchema(schemaInfo, schema);
        return cmd;
    }

    public static ByteBuf newGetSchemaResponse(long requestId, SchemaInfo schemaInfo, SchemaVersion version) {
        return serializeWithSize(newGetSchemaResponseCommand(requestId, schemaInfo, version));
    }

    public static BaseCommand newGetSchemaResponseErrorCommand(long requestId, ServerError error, String errorMessage) {
        BaseCommand cmd = localCmd(Type.GET_SCHEMA_RESPONSE);
        cmd.setGetSchemaResponse()
                .setRequestId(requestId)
                .setErrorCode(error)
                .setErrorMessage(errorMessage);
        return cmd;
    }

    public static ByteBuf newGetSchemaResponseError(long requestId, ServerError error, String errorMessage) {
        return serializeWithSize(newGetSchemaResponseErrorCommand(requestId, error, errorMessage));
    }

    public static ByteBuf newGetOrCreateSchema(long requestId, String topic, String producerName,
                                               SchemaInfo schemaInfo) {
        BaseCommand cmd = localCmd(Type.GET_OR_CREATE_SCHEMA);
        Schema schema = cmd.setGetOrCreateSchema()
                .setRequestId(requestId)
                .setProducerName(producerName)
                .setTopic(topic)
                .setSchema();
        convertSchema(schemaInfo, schema);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newGetOrCreateSchemaResponseCommand(long requestId, SchemaVersion schemaVersion) {
        BaseCommand cmd = localCmd(Type.GET_OR_CREATE_SCHEMA_RESPONSE);
        cmd.setGetOrCreateSchemaResponse()
                .setRequestId(requestId)
                .setSchemaVersion(schemaVersion.bytes());
        return cmd;
    }

    public static ByteBuf newGetOrCreateSchemaResponse(long requestId, SchemaVersion schemaVersion) {
        return serializeWithSize(newGetOrCreateSchemaResponseCommand(requestId, schemaVersion));
    }

    public static BaseCommand newGetOrCreateSchemaResponseErrorCommand(long requestId, ServerError error,
            String errorMessage) {
        BaseCommand cmd = localCmd(Type.GET_OR_CREATE_SCHEMA_RESPONSE);
        cmd.setGetOrCreateSchemaResponse()
                .setRequestId(requestId)
                .setErrorCode(error)
                .setErrorMessage(errorMessage);
        return cmd;
    }

    public static ByteBuf newGetOrCreateSchemaResponseError(long requestId, ServerError error, String errorMessage) {
        BaseCommand cmd = localCmd(Type.GET_OR_CREATE_SCHEMA_RESPONSE);
        cmd.setGetOrCreateSchemaResponse()
                .setRequestId(requestId)
                .setErrorCode(error)
                .setErrorMessage(errorMessage);
        return serializeWithSize(cmd);
    }

    // ---- transaction related ----

    public static ByteBuf newTxn(long tcId, long requestId, long ttlMillis) {
        return newTxn(tcId, requestId, ttlMillis, false);
    }

    public static ByteBuf newTxn(long tcId, long requestId, long ttlMillis, boolean scalable) {
        BaseCommand cmd = localCmd(Type.NEW_TXN);
        cmd.setNewTxn()
                .setTcId(tcId)
                .setRequestId(requestId)
                .setTxnTtlMillis(ttlMillis)
                .setScalable(scalable);
        return serializeWithSize(cmd);
    }

    public static BaseCommand newTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.NEW_TXN_RESPONSE);
        cmd.setNewTxnResponse()
                .setRequestId(requestId)
                .setTxnidMostBits(txnIdMostBits)
                .setTxnidLeastBits(txnIdLeastBits);
        return cmd;
    }

    public static BaseCommand newTxnResponse(long requestId, long txnIdMostBits, ServerError error, String errorMsg) {
        BaseCommand cmd = localCmd(Type.NEW_TXN_RESPONSE);
        CommandNewTxnResponse response = cmd.setNewTxnResponse()
                .setRequestId(requestId)
                .setTxnidMostBits(txnIdMostBits)
                .setError(error);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return cmd;
    }

    public static ByteBuf newAddPartitionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits,
                                               List<String> partitions) {
        return newAddPartitionToTxn(requestId, txnIdLeastBits, txnIdMostBits, partitions, false);
    }

    public static ByteBuf newAddPartitionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits,
                                               List<String> partitions, boolean scalable) {
        BaseCommand cmd = localCmd(Type.ADD_PARTITION_TO_TXN);
        CommandAddPartitionToTxn req = cmd.setAddPartitionToTxn()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setScalable(scalable);
        if (partitions != null) {
            partitions.forEach(req::addPartition);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAddPartitionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.ADD_PARTITION_TO_TXN_RESPONSE);
        cmd.setAddPartitionToTxnResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAddPartitionToTxnResponse(long requestId,
                                                       long txnIdLeastBits,
                                                       long txnIdMostBits,
                                                       ServerError error,
                                                       String errorMsg) {
        BaseCommand cmd = localCmd(Type.ADD_PARTITION_TO_TXN_RESPONSE);
        CommandAddPartitionToTxnResponse response = cmd.setAddPartitionToTxnResponse()
                .setRequestId(requestId)
                .setError(error)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);

        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAddSubscriptionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits,
            List<Subscription> subscriptions) {
        return newAddSubscriptionToTxn(requestId, txnIdLeastBits, txnIdMostBits, subscriptions, false);
    }

    public static ByteBuf newAddSubscriptionToTxn(long requestId, long txnIdLeastBits, long txnIdMostBits,
            List<Subscription> subscriptions, boolean scalable) {
        BaseCommand cmd = localCmd(Type.ADD_SUBSCRIPTION_TO_TXN);
        CommandAddSubscriptionToTxn add = cmd.setAddSubscriptionToTxn()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setScalable(scalable);
        subscriptions.forEach(s -> add.addSubscription().copyFrom(s));
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAddSubscriptionToTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.ADD_SUBSCRIPTION_TO_TXN_RESPONSE);
        cmd.setAddSubscriptionToTxnResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newAddSubscriptionToTxnResponse(long requestId, long txnIdLeastBits,
                                                          long txnIdMostBits, ServerError error, String errorMsg) {
        BaseCommand cmd = localCmd(Type.ADD_SUBSCRIPTION_TO_TXN_RESPONSE);
        CommandAddSubscriptionToTxnResponse response = cmd.setAddSubscriptionToTxnResponse()
                .setRequestId(requestId)
                .setTxnidMostBits(txnIdMostBits)
                .setTxnidLeastBits(txnIdLeastBits)
                .setError(error);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return serializeWithSize(cmd);
    }

    public static BaseCommand newEndTxn(long requestId, long txnIdLeastBits, long txnIdMostBits, TxnAction txnAction) {
        return newEndTxn(requestId, txnIdLeastBits, txnIdMostBits, txnAction, false);
    }

    public static BaseCommand newEndTxn(long requestId, long txnIdLeastBits, long txnIdMostBits, TxnAction txnAction,
                                        boolean scalable) {
        BaseCommand cmd = localCmd(Type.END_TXN);
        cmd.setEndTxn()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits).setTxnidMostBits(txnIdMostBits)
                .setTxnAction(txnAction)
                .setScalable(scalable);
        return cmd;
    }

    public static BaseCommand newEndTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.END_TXN_RESPONSE);
        cmd.setEndTxnResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);
        return cmd;
    }

    public static BaseCommand newEndTxnResponse(long requestId, long txnIdLeastBits, long txnIdMostBits,
                                                ServerError error, String errorMsg) {
        BaseCommand cmd = localCmd(Type.END_TXN_RESPONSE);
        CommandEndTxnResponse response = cmd.setEndTxnResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setError(error);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return cmd;
    }

    public static ByteBuf newEndTxnOnPartition(long requestId, long txnIdLeastBits, long txnIdMostBits, String topic,
                                               TxnAction txnAction, long lowWaterMark) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_PARTITION);
        cmd.setEndTxnOnPartition()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setTopic(topic)
                .setTxnAction(txnAction)
                .setTxnidLeastBitsOfLowWatermark(lowWaterMark);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newEndTxnOnPartitionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_PARTITION_RESPONSE);
        cmd.setEndTxnOnPartitionResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newEndTxnOnPartitionResponse(long requestId, ServerError error, String errorMsg,
                                                       long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_PARTITION_RESPONSE);
        CommandEndTxnOnPartitionResponse response = cmd.setEndTxnOnPartitionResponse()
                .setRequestId(requestId)
                .setTxnidMostBits(txnIdMostBits)
                .setTxnidLeastBits(txnIdLeastBits)
                .setError(error);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newEndTxnOnSubscription(long requestId, long txnIdLeastBits, long txnIdMostBits, String topic,
            String subscription, TxnAction txnAction, long lowWaterMark) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_SUBSCRIPTION);
        cmd.setEndTxnOnSubscription()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setTxnAction(txnAction)
                .setTxnidLeastBitsOfLowWatermark(lowWaterMark)
                .setSubscription()
                .setTopic(topic)
                .setSubscription(subscription);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newEndTxnOnSubscriptionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_SUBSCRIPTION_RESPONSE);
        cmd.setEndTxnOnSubscriptionResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newEndTxnOnSubscriptionResponse(long requestId, long txnIdLeastBits, long txnIdMostBits,
                                                          ServerError error, String errorMsg) {
        BaseCommand cmd = localCmd(Type.END_TXN_ON_SUBSCRIPTION_RESPONSE);
        CommandEndTxnOnSubscriptionResponse response = cmd.setEndTxnOnSubscriptionResponse()
                .setRequestId(requestId)
                .setTxnidLeastBits(txnIdLeastBits)
                .setTxnidMostBits(txnIdMostBits)
                .setError(error);
        if (errorMsg != null) {
            response.setMessage(errorMsg);
        }
        return serializeWithSize(cmd);
    }

    public static BaseCommand newWatchTopicList(
            long requestId, long watcherId, String namespace, String topicsPattern, String topicsHash) {
        BaseCommand cmd = localCmd(Type.WATCH_TOPIC_LIST);
        cmd.setWatchTopicList()
                .setRequestId(requestId)
                .setNamespace(namespace)
                .setTopicsPattern(topicsPattern)
                .setWatcherId(watcherId);
        if (topicsHash != null) {
            cmd.getWatchTopicList()
                    .setTopicsHash(topicsHash);
        }
        return cmd;
    }

    /***
     * @param topics topic names which are matching, the topic name contains the partition suffix.
     */
    public static BaseCommand newWatchTopicListSuccess(long requestId, long watcherId, String topicsHash,
                                                       Collection<String> topics) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_TOPIC_LIST_SUCCESS);
        cmd.setWatchTopicListSuccess()
                .setRequestId(requestId)
                .setWatcherId(watcherId);
        if (topicsHash != null) {
                cmd.getWatchTopicListSuccess().setTopicsHash(topicsHash);
        }
        if (topics != null && !topics.isEmpty()) {
                cmd.getWatchTopicListSuccess().addAllTopics(topics);
        }
        return cmd;
    }

    /**
     * @param deletedTopics topic names deleted(contains the partition suffix).
     * @param newTopics topics names added(contains the partition suffix).
     */
    public static BaseCommand newWatchTopicUpdate(long watcherId,
                                              List<String> newTopics, List<String> deletedTopics, String topicsHash) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_TOPIC_UPDATE);
        cmd.setWatchTopicUpdate()
                .setWatcherId(watcherId)
                .setTopicsHash(topicsHash)
                .addAllNewTopics(newTopics)
                .addAllDeletedTopics(deletedTopics);
        return cmd;
    }

    public static BaseCommand newWatchTopicListClose(long watcherId, long requestId) {
        BaseCommand cmd = localCmd(Type.WATCH_TOPIC_LIST_CLOSE);
        cmd.setWatchTopicListClose()
                .setRequestId(requestId)
                .setWatcherId(watcherId);
        return cmd;
    }

    // --- Scalable topic commands ---

    public static ByteBuf newScalableTopicLookup(long sessionId, String topic) {
        return newScalableTopicLookup(sessionId, topic, true);
    }

    public static ByteBuf newScalableTopicLookup(long sessionId, String topic, boolean createIfMissing) {
        BaseCommand cmd = localCmd(Type.SCALABLE_TOPIC_LOOKUP);
        cmd.setScalableTopicLookup()
                .setSessionId(sessionId)
                .setTopic(topic)
                .setCreateIfMissing(createIfMissing);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newScalableTopicClose(long sessionId) {
        BaseCommand cmd = localCmd(Type.SCALABLE_TOPIC_CLOSE);
        cmd.setScalableTopicClose()
                .setSessionId(sessionId);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newScalableTopicUpdate(long sessionId, String resolvedTopicName,
                                                 ScalableTopicDAG dag) {
        BaseCommand cmd = new BaseCommand().setType(Type.SCALABLE_TOPIC_UPDATE);
        CommandScalableTopicUpdate update = cmd.setScalableTopicUpdate()
                .setSessionId(sessionId);
        // resolved_topic_name is optional on the wire; guard against null because the
        // lightproto setter would NPE rather than leave the field unset.
        if (resolvedTopicName != null) {
            update.setResolvedTopicName(resolvedTopicName);
        }
        update.setDag().copyFrom(dag);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newScalableTopicError(long sessionId, ServerError error, String message) {
        BaseCommand cmd = new BaseCommand().setType(Type.SCALABLE_TOPIC_UPDATE);
        cmd.setScalableTopicUpdate()
                .setSessionId(sessionId)
                .setError(error)
                .setMessage(message);
        return serializeWithSize(cmd);
    }

    /**
     * Client -> Broker: register as a scalable consumer (Stream or Checkpoint) and
     * request the initial segment assignment. The broker leader persists the
     * registration and replies with a {@link CommandScalableTopicSubscribeResponse}.
     */
    public static ByteBuf newScalableTopicSubscribe(long requestId, String topic,
                                                     String subscription, String consumerName,
                                                     long consumerId,
                                                     ScalableConsumerType consumerType) {
        BaseCommand cmd = localCmd(Type.SCALABLE_TOPIC_SUBSCRIBE);
        cmd.setScalableTopicSubscribe()
                .setRequestId(requestId)
                .setTopic(topic)
                .setSubscription(subscription)
                .setConsumerName(consumerName)
                .setConsumerId(consumerId)
                .setConsumerType(consumerType);
        return serializeWithSize(cmd);
    }

    /**
     * Client -> Broker: a scalable consumer is cleanly leaving its subscription; the
     * controller unregisters it and rebalances immediately instead of waiting out the
     * disconnect grace period. Acknowledged with {@code CommandSuccess}.
     */
    public static ByteBuf newScalableTopicUnsubscribe(long requestId, long consumerId) {
        BaseCommand cmd = localCmd(Type.SCALABLE_TOPIC_UNSUBSCRIBE);
        cmd.setScalableTopicUnsubscribe()
                .setRequestId(requestId)
                .setConsumerId(consumerId);
        return serializeWithSize(cmd);
    }

    /**
     * Broker -> Client: response to a scalable-topic subscribe request. On success the
     * caller must populate the nested {@link ScalableConsumerAssignment} via
     * {@code response.setAssignment()} before serializing; on failure the error and
     * message should be set instead.
     */
    public static ByteBuf newScalableTopicSubscribeResponse(long requestId,
                                                             ScalableConsumerAssignment assignment) {
        BaseCommand cmd = new BaseCommand().setType(Type.SCALABLE_TOPIC_SUBSCRIBE_RESPONSE);
        CommandScalableTopicSubscribeResponse response = cmd.setScalableTopicSubscribeResponse()
                .setRequestId(requestId);
        response.setAssignment().copyFrom(assignment);
        return serializeWithSize(cmd);
    }

    public static ByteBuf newScalableTopicSubscribeError(long requestId, ServerError error, String message) {
        BaseCommand cmd = new BaseCommand().setType(Type.SCALABLE_TOPIC_SUBSCRIBE_RESPONSE);
        cmd.setScalableTopicSubscribeResponse()
                .setRequestId(requestId)
                .setError(error)
                .setMessage(message);
        return serializeWithSize(cmd);
    }

    /**
     * Broker -> Client: push a new segment assignment to a previously-subscribed scalable
     * consumer after a rebalance.
     */
    public static ByteBuf newScalableTopicAssignmentUpdate(long consumerId,
                                                            ScalableConsumerAssignment assignment) {
        BaseCommand cmd = new BaseCommand().setType(Type.SCALABLE_TOPIC_ASSIGNMENT_UPDATE);
        CommandScalableTopicAssignmentUpdate update = cmd.setScalableTopicAssignmentUpdate()
                .setConsumerId(consumerId);
        update.setAssignment().copyFrom(assignment);
        return serializeWithSize(cmd);
    }

    /**
     * Client -> Broker: open a scalable-topics watch session.
     *
     * @param watchId         client-assigned watch identifier
     * @param namespace       tenant/namespace to scope the watch to
     * @param propertyFilters AND filters; empty / null = match all topics in the namespace
     * @param currentHash     optional hash of the client's currently-known topic set.
     *                        Pass on reconnect to let the broker skip the snapshot when
     *                        state hasn't changed; pass {@code null} on first subscribe.
     */
    public static ByteBuf newWatchScalableTopics(long watchId, String namespace,
                                                  java.util.Map<String, String> propertyFilters,
                                                  String currentHash) {
        BaseCommand cmd = localCmd(Type.WATCH_SCALABLE_TOPICS);
        org.apache.pulsar.common.api.proto.CommandWatchScalableTopics watch =
                cmd.setWatchScalableTopics()
                        .setWatchId(watchId)
                        .setNamespace(namespace);
        if (propertyFilters != null) {
            for (var entry : propertyFilters.entrySet()) {
                watch.addPropertyFilter()
                        .setKey(entry.getKey())
                        .setValue(entry.getValue());
            }
        }
        if (currentHash != null) {
            watch.setCurrentHash(currentHash);
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newWatchScalableTopicsClose(long watchId) {
        BaseCommand cmd = localCmd(Type.WATCH_SCALABLE_TOPICS_CLOSE);
        cmd.setWatchScalableTopicsClose().setWatchId(watchId);
        return serializeWithSize(cmd);
    }

    /**
     * Broker -> Client: emit a full snapshot of the matching topic set. Sent on initial
     * subscribe and on every reconnect-resync; the client replaces its local state.
     */
    public static ByteBuf newWatchScalableTopicsSnapshot(long watchId,
                                                          java.util.Collection<String> topics) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_SCALABLE_TOPICS_UPDATE);
        var update = cmd.setWatchScalableTopicsUpdate().setWatchId(watchId);
        var snapshot = update.setSnapshot();
        for (String t : topics) {
            snapshot.addTopic(t);
        }
        return serializeWithSize(cmd);
    }

    /**
     * Broker -> Client: emit an incremental membership change. Either {@code added} or
     * {@code removed} (or both) may be empty. Apply removed before added when both
     * appear together.
     */
    public static ByteBuf newWatchScalableTopicsDiff(long watchId,
                                                     java.util.Collection<String> added,
                                                     java.util.Collection<String> removed) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_SCALABLE_TOPICS_UPDATE);
        var update = cmd.setWatchScalableTopicsUpdate().setWatchId(watchId);
        var diff = update.setDiff();
        if (added != null) {
            for (String t : added) {
                diff.addAdded(t);
            }
        }
        if (removed != null) {
            for (String t : removed) {
                diff.addRemoved(t);
            }
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newWatchScalableTopicsError(long watchId, ServerError error, String message) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_SCALABLE_TOPICS_UPDATE);
        cmd.setWatchScalableTopicsUpdate()
                .setWatchId(watchId)
                .setError(error)
                .setMessage(message);
        return serializeWithSize(cmd);
    }

    // --- Transaction-coordinator assignment watch ---

    /** Client -> Broker: open the TC-assignment watch. */
    public static ByteBuf newWatchTcAssignments(long watchId) {
        BaseCommand cmd = localCmd(Type.WATCH_TC_ASSIGNMENTS);
        cmd.setWatchTcAssignments().setWatchId(watchId);
        return serializeWithSize(cmd);
    }

    /** Client -> Broker: close the TC-assignment watch. */
    public static ByteBuf newWatchTcAssignmentsClose(long watchId) {
        BaseCommand cmd = localCmd(Type.WATCH_TC_ASSIGNMENTS_CLOSE);
        cmd.setWatchTcAssignmentsClose().setWatchId(watchId);
        return serializeWithSize(cmd);
    }

    /**
     * Broker -> Client: emit the full {@code partition -> leader} snapshot. Sent on initial watch
     * and again, in full, on every leadership change. A partition currently mid-election is simply
     * absent from {@code leaders}; the client parks transactions routed there until a later
     * snapshot fills it in. URLs in a leader entry may be {@code null} (broker advertises only one
     * of plaintext / TLS).
     *
     * @param leaders partition -> {brokerServiceUrl, brokerServiceUrlTls}
     */
    public static ByteBuf newWatchTcAssignmentsSnapshot(long watchId, int parallelism,
            java.util.Map<Integer, String[]> leaders) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_TC_ASSIGNMENTS_UPDATE);
        var snapshot = cmd.setWatchTcAssignmentsUpdate().setWatchId(watchId)
                .setSnapshot().setParallelism(parallelism);
        for (var entry : leaders.entrySet()) {
            String[] urls = entry.getValue();
            var assignment = snapshot.addAssignment().setTcId(entry.getKey());
            if (urls[0] != null) {
                assignment.setBrokerServiceUrl(urls[0]);
            }
            if (urls[1] != null) {
                assignment.setBrokerServiceUrlTls(urls[1]);
            }
        }
        return serializeWithSize(cmd);
    }

    public static ByteBuf newWatchTcAssignmentsError(long watchId, ServerError error, String message) {
        BaseCommand cmd = new BaseCommand().setType(Type.WATCH_TC_ASSIGNMENTS_UPDATE);
        cmd.setWatchTcAssignmentsUpdate()
                .setWatchId(watchId)
                .setError(error)
                .setMessage(message);
        return serializeWithSize(cmd);
    }

    public static ByteBuf serializeWithSize(BaseCommand cmd) {
        return serializeWithPrecalculatedSerializedSize(cmd, cmd.getSerializedSize());
    }

    public static ByteBuf serializeWithPrecalculatedSerializedSize(BaseCommand cmd, int cmdSize) {
        // / Wire format
        // [TOTAL_SIZE] [CMD_SIZE][CMD]
        int totalSize = cmdSize + 4;
        int frameSize = totalSize + 4;

        ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(frameSize, frameSize);

        // Prepend 2 lengths to the buffer
        buf.writeInt(totalSize);
        buf.writeInt(cmdSize);
        cmd.writeTo(buf);
        return buf;
    }

    private static ByteBufPair serializeCommandSendWithSize(BaseCommand cmd, ChecksumType checksumType,
            MessageMetadata msgMetadata, ByteBuf payload) {
        // / Wire format
        // [TOTAL_SIZE] [CMD_SIZE][CMD] [MAGIC_NUMBER][CHECKSUM] [METADATA_SIZE][METADATA] [PAYLOAD]

        int cmdSize = cmd.getSerializedSize();
        int msgMetadataSize = msgMetadata.getSerializedSize();
        int payloadSize = payload.readableBytes();
        int magicAndChecksumLength = ChecksumType.Crc32c.equals(checksumType) ? (2 + 4 /* magic + checksumLength*/) : 0;
        boolean includeChecksum = magicAndChecksumLength > 0;
        // cmdLength + cmdSize + magicLength +
        // checksumSize + msgMetadataLength +
        // msgMetadataSize
        int headerContentSize = 4 + cmdSize + magicAndChecksumLength + 4 + msgMetadataSize;
        int totalSize = headerContentSize + payloadSize;
        int headersSize = 4 + headerContentSize; // totalSize + headerLength
        int checksumReaderIndex = -1;

        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.buffer(headersSize, headersSize);
        try {
            headers.writeInt(totalSize); // External frame

            // Write cmd
            headers.writeInt(cmdSize);
            cmd.writeTo(headers);

            // Create checksum placeholder
            if (includeChecksum) {
                headers.writeShort(magicCrc32c);
                checksumReaderIndex = headers.writerIndex();
                headers.writerIndex(headers.writerIndex() + checksumSize); // skip 4 bytes of checksum
            }

            // Write metadata
            headers.writeInt(msgMetadataSize);
            msgMetadata.writeTo(headers);

            // write checksum at created checksum-placeholder
            if (includeChecksum) {
                headers.markReaderIndex();
                headers.readerIndex(checksumReaderIndex + checksumSize);
                int metadataChecksum = computeChecksum(headers);
                int computedChecksum = resumeChecksum(metadataChecksum, payload);
                // set computed checksum
                headers.setInt(checksumReaderIndex, computedChecksum);
                headers.resetReaderIndex();
            }

            // Create the pair last so it becomes the single owner of both buffers on success: if anything above
            // throws (e.g. an OOM while serializing the command or metadata), the header is released here instead
            // of being orphaned. The payload is deliberately not touched on failure; releasing it on a failed
            // send remains a pre-existing gap on the caller side.
            return ByteBufPair.get(headers, payload);
        } catch (Throwable t) {
            ReferenceCountUtil.safeRelease(headers);
            throw t;
        }
    }

    public static ByteBuf addBrokerEntryMetadata(ByteBuf headerAndPayload,
                                                 Set<BrokerEntryMetadataInterceptor> interceptors) {
        return addBrokerEntryMetadata(headerAndPayload, interceptors, -1);
    }

    public static ByteBuf addBrokerEntryMetadata(ByteBuf headerAndPayload,
                                                 Set<BrokerEntryMetadataInterceptor> brokerInterceptors,
                                                 int numberOfMessages) {
        //   | BROKER_ENTRY_METADATA_MAGIC_NUMBER | BROKER_ENTRY_METADATA_SIZE |         BROKER_ENTRY_METADATA         |
        //   |         2 bytes                    |       4 bytes              |    BROKER_ENTRY_METADATA_SIZE bytes   |

        BrokerEntryMetadata brokerEntryMetadata = BROKER_ENTRY_METADATA.get();
        brokerEntryMetadata.clear();
        for (BrokerEntryMetadataInterceptor interceptor : brokerInterceptors) {
            interceptor.intercept(brokerEntryMetadata);
            if (numberOfMessages >= 0) {
                interceptor.interceptWithNumberOfMessages(brokerEntryMetadata, numberOfMessages);
            }
        }

        int brokerMetaSize = brokerEntryMetadata.getSerializedSize();
        int payloadSize = headerAndPayload.readableBytes();

        if (payloadSize <= BROKER_ENTRY_METADATA_COPY_THRESHOLD) {
            // For small payloads, produce a single contiguous buffer. A composite reaching the socket goes through
            // nioBuffers(), which allocates two NIO views per component on every flush (BK write and each consumer
            // dispatch), and makes every metadata parse walk the components. At this size the copy is cheaper than
            // that, and it happens once at publish while the entry is written and parsed many more times.
            int totalSize = 6 + brokerMetaSize + payloadSize;
            ByteBuf entry = PulsarByteBufAllocator.DEFAULT.buffer(totalSize, totalSize);
            entry.writeShort(Commands.magicBrokerEntryMetadata);
            entry.writeInt(brokerMetaSize);
            brokerEntryMetadata.writeTo(entry);
            entry.writeBytes(headerAndPayload, headerAndPayload.readerIndex(), payloadSize);
            headerAndPayload.release();
            return entry;
        }

        // For large payloads the copy would cost more than the per-flush view allocations it saves.
        ByteBuf brokerMeta =
                PulsarByteBufAllocator.DEFAULT.buffer(brokerMetaSize + 6, brokerMetaSize + 6);
        brokerMeta.writeShort(Commands.magicBrokerEntryMetadata);
        brokerMeta.writeInt(brokerMetaSize);
        brokerEntryMetadata.writeTo(brokerMeta);

        CompositeByteBuf compositeByteBuf = PulsarByteBufAllocator.DEFAULT.compositeBuffer();
        compositeByteBuf.addComponents(true, brokerMeta, headerAndPayload);
        return compositeByteBuf;
    }

    /**
     * Moves the readerIndex ahead skipping possible BrokerEntryMetadata if it exists in the header and payload
     * buffer.
     * @param headerAndPayload the header and payload buffer
     * @return the header and payload buffer passed as parameter
     */
    public static ByteBuf skipBrokerEntryMetadataIfExist(ByteBuf headerAndPayload) {
        int readerIndex = headerAndPayload.readerIndex();
        if (headerAndPayload.getShort(readerIndex) == magicBrokerEntryMetadata) {
            headerAndPayload.skipBytes(Short.BYTES);
            int brokerEntryMetadataSize = headerAndPayload.readInt();
            headerAndPayload.skipBytes(brokerEntryMetadataSize);
        }
        return headerAndPayload;
    }

    /**
     * Parses the broker entry metadata from the header and payload buffer and returns a new BrokerEntryMetadata
     * instance if the broker entry metadata exists in the header and payload buffer. Null is returned if the
     * broker entry metadata does not exist in the header and payload buffer.
     * The readerIndex of the headerAndPayload buffer is advanced.
     *
     * @param headerAndPayload the header and payload buffer
     * @return broker entry metadata or null
     */
    public static BrokerEntryMetadata parseBrokerEntryMetadataIfExist(ByteBuf headerAndPayload) {
        return parseOrPeekBrokerEntryMetadataIfExist(headerAndPayload, null, false);
    }

    /**
     * Parses the broker entry metadata from the header and payload buffer and returns a new BrokerEntryMetadata
     * instance if the broker entry metadata exists in the header and payload buffer. Null is returned if the
     * broker entry metadata does not exist in the header and payload buffer.
     * The readerIndex of the headerAndPayload buffer is not advanced.
     *
     * @param headerAndPayload the header and payload buffer
     * @return broker entry metadata or null
     */
    public static BrokerEntryMetadata peekBrokerEntryMetadataIfExist(
            ByteBuf headerAndPayload) {
        return parseOrPeekBrokerEntryMetadataIfExist(headerAndPayload, null, true);
    }

    /**
     * Internal method for parsing and peeking broker entry metadata.
     * @param headerAndPayload header and payload buffer
     * @param brokerEntryMetadata the broker entry metadata instance to reuse, null if a new instance should be created
     * @param peek when true, the readerIndex of the headerAndPayload buffer is resetted to the original
     * @return the broker entry metadata instance or null
     */
    private static BrokerEntryMetadata parseOrPeekBrokerEntryMetadataIfExist(
            ByteBuf headerAndPayload, BrokerEntryMetadata brokerEntryMetadata, boolean peek) {
        int readerIndex = headerAndPayload.readerIndex();
        if (headerAndPayload.getShort(readerIndex) == magicBrokerEntryMetadata) {
            headerAndPayload.skipBytes(Short.BYTES);
            try {
                int brokerEntryMetadataSize = headerAndPayload.readInt();
                if (brokerEntryMetadata == null) {
                    brokerEntryMetadata = new BrokerEntryMetadata();
                }
                brokerEntryMetadata.parseFrom(headerAndPayload, brokerEntryMetadataSize);
                return brokerEntryMetadata;
            } finally {
                if (peek) {
                    headerAndPayload.readerIndex(readerIndex);
                }
            }
        } else {
            return null;
        }
    }

    /**
     * Peeks the BrokerEntryMetadata from the given payload and applies the function to the result.
     * null will be passed to the function if no BrokerEntryMetadata is found.
     * The function shouldn't return the BrokerEntryMetadata instance or reference it after the function completes
     * since it's a ThreadLocal instance that is reused.
     *
     * @param headerAndPayload the header and payload of the message
     * @param function the function to apply to the BrokerEntryMetadata
     * @param <T> the return type of the function
     * @return the result of the function
     */
    public static <T> T peekBrokerEntryMetadataToObject(ByteBuf headerAndPayload,
                                                        Function<BrokerEntryMetadata, T> function) {
        BrokerEntryMetadata brokerEntryMetadata =
                parseOrPeekBrokerEntryMetadataIfExist(headerAndPayload, BROKER_ENTRY_METADATA.get(), true);
        return function.apply(brokerEntryMetadata);
    }

    /**
     * Peeks the BrokerEntryMetadata from the given payload and applies a function returning a long value to the result.
     * null will be passed to the function if no BrokerEntryMetadata is found. The function shouldn't reference the
     * BrokerEntryMetadata instance after the function completes since it's a ThreadLocal instance that is reused.
     *
     * @param headerAndPayload the header and payload of the message
     * @param function the function to apply to the BrokerEntryMetadata
     * @return the result of the function
     */
    public static long peekBrokerEntryMetadataToLong(ByteBuf headerAndPayload,
                                                     ToLongFunction<BrokerEntryMetadata> function) {
        BrokerEntryMetadata brokerEntryMetadata =
                parseOrPeekBrokerEntryMetadataIfExist(headerAndPayload, BROKER_ENTRY_METADATA.get(), true);
        return function.applyAsLong(brokerEntryMetadata);
    }

    /**
     * Peeks the BrokerEntryMetadata from the given payload and consumes the value using a function.
     * null will be passed to the function if no BrokerEntryMetadata is found.
     * The function shouldn't keep a reference to the BrokerEntryMetadata instance after the call completes
     * since it's a ThreadLocal instance that is reused.
     *
     * @param headerAndPayload the header and payload of the message
     * @param function the function to apply to the BrokerEntryMetadata
     */
    public static void peekBrokerEntryMetadataAndConsume(ByteBuf headerAndPayload,
                                                         Consumer<BrokerEntryMetadata> function) {
        BrokerEntryMetadata brokerEntryMetadata =
                parseOrPeekBrokerEntryMetadataIfExist(headerAndPayload, BROKER_ENTRY_METADATA.get(), true);
        function.accept(brokerEntryMetadata);
    }

    public static ByteBuf serializeMetadataAndPayload(ChecksumType checksumType,
                                                      MessageMetadata msgMetadata, ByteBuf payload) {
        // / Wire format
        // [MAGIC_NUMBER][CHECKSUM] [METADATA_SIZE][METADATA] [PAYLOAD]
        int msgMetadataSize = msgMetadata.getSerializedSize();
        int payloadSize = payload.readableBytes();
        int magicAndChecksumLength = ChecksumType.Crc32c.equals(checksumType) ? (2 + 4 /* magic + checksumLength*/) : 0;
        boolean includeChecksum = magicAndChecksumLength > 0;
        int headerContentSize = magicAndChecksumLength + 4 + msgMetadataSize; // magicLength +
                                                                              // checksumSize + msgMetadataLength +
                                                                              // msgMetadataSize
        int checksumReaderIndex = -1;
        int totalSize = headerContentSize + payloadSize;

        ByteBuf metadataAndPayload = PulsarByteBufAllocator.DEFAULT.buffer(totalSize, totalSize);

        // Create checksum placeholder
        if (includeChecksum) {
            metadataAndPayload.writeShort(magicCrc32c);
            checksumReaderIndex = metadataAndPayload.writerIndex();
            metadataAndPayload.writerIndex(metadataAndPayload.writerIndex()
                    + checksumSize); // skip 4 bytes of checksum
        }

        // Write metadata
        metadataAndPayload.writeInt(msgMetadataSize);
        msgMetadata.writeTo(metadataAndPayload);

        // write checksum at created checksum-placeholder
        if (includeChecksum) {
            metadataAndPayload.markReaderIndex();
            metadataAndPayload.readerIndex(checksumReaderIndex + checksumSize);
            int metadataChecksum = computeChecksum(metadataAndPayload);
            int computedChecksum = resumeChecksum(metadataChecksum, payload);
            // set computed checksum
            metadataAndPayload.setInt(checksumReaderIndex, computedChecksum);
            metadataAndPayload.resetReaderIndex();
        }
        metadataAndPayload.writeBytes(payload);

        return metadataAndPayload;
    }

    public static long initBatchMessageMetadata(MessageMetadata messageMetadata,
            MessageMetadata builder) {
        messageMetadata.setPublishTime(builder.getPublishTime());
        messageMetadata.setProducerName(builder.getProducerName());
        messageMetadata.setSequenceId(builder.getSequenceId());

        // Attach the key to the message metadata.
        if (builder.hasPartitionKey()) {
            messageMetadata.setPartitionKey(builder.getPartitionKey());
            messageMetadata.setPartitionKeyB64Encoded(builder.isPartitionKeyB64Encoded());
        }
        if (builder.hasOrderingKey()) {
            messageMetadata.setOrderingKey(builder.getOrderingKey());
        }
        if (builder.hasReplicatedFrom()) {
            messageMetadata.setReplicatedFrom(builder.getReplicatedFrom());
        }
        if (builder.getReplicateTosCount() > 0) {
            for (int i = 0; i < builder.getReplicateTosCount(); i++) {
                messageMetadata.addReplicateTo(builder.getReplicateToAt(i));
            }
        }
        if (builder.hasSchemaVersion()) {
            messageMetadata.setSchemaVersion(builder.getSchemaVersion());
        }
        if (builder.hasSchemaId()) {
            messageMetadata.setSchemaId(builder.getSchemaId());
        }

        return builder.getSequenceId();
    }

    public static ByteBuf serializeSingleMessageInBatchWithPayload(
            SingleMessageMetadata singleMessageMetadata,
            ByteBuf payload, ByteBuf batchBuffer) {
        singleMessageMetadata.setPayloadSize(payload.readableBytes());

        // serialize meta-data size, meta-data and payload for single message in batch
        batchBuffer.writeInt(singleMessageMetadata.getSerializedSize());
        singleMessageMetadata.writeTo(batchBuffer);
        return batchBuffer.writeBytes(payload);
    }

    public static ByteBuf serializeSingleMessageInBatchWithPayload(MessageMetadata msg,
            ByteBuf payload, ByteBuf batchBuffer) {
        // build single message meta-data
        SingleMessageMetadata smm = LOCAL_SINGLE_MESSAGE_METADATA.get();
        smm.clear();

        if (msg.hasPartitionKey()) {
            smm.setPartitionKey(msg.getPartitionKey());
            smm.setPartitionKeyB64Encoded(msg.isPartitionKeyB64Encoded());
        }
        if (msg.hasOrderingKey()) {
            smm.setOrderingKey(msg.getOrderingKey());
        }
        for (int i = 0; i < msg.getPropertiesCount(); i++) {
            smm.addProperty()
                    .setKey(msg.getPropertyAt(i).getKey())
                    .setValue(msg.getPropertyAt(i).getValue());
        }

        if (msg.hasEventTime()) {
            smm.setEventTime(msg.getEventTime());
        }

        if (msg.hasSequenceId()) {
            smm.setSequenceId(msg.getSequenceId());
        }

        if (msg.hasNullValue()) {
            smm.setNullValue(msg.isNullValue());
        }

        if (msg.hasNullPartitionKey()) {
            smm.setNullPartitionKey(msg.isNullPartitionKey());
        }

        return serializeSingleMessageInBatchWithPayload(smm, payload, batchBuffer);
    }

    public static ByteBuf deSerializeSingleMessageInBatch(ByteBuf uncompressedPayload,
            SingleMessageMetadata singleMessageMetadata, int index, int batchSize)
            throws IOException {
        if (uncompressedPayload.readableBytes() < Integer.BYTES) {
            throw new IOException("Truncated single message metadata size in batch: readableBytes="
                    + uncompressedPayload.readableBytes() + ", index=" + index + ", batchSize=" + batchSize);
        }
        long singleMetaSize = uncompressedPayload.readUnsignedInt();
        if (singleMetaSize > uncompressedPayload.readableBytes()) {
            throw new IOException("Truncated single message metadata in batch: metadataSize=" + singleMetaSize
                    + ", readableBytes=" + uncompressedPayload.readableBytes()
                    + ", index=" + index + ", batchSize=" + batchSize);
        }
        try {
            singleMessageMetadata.parseFrom(uncompressedPayload, (int) singleMetaSize);
        } catch (IndexOutOfBoundsException | IllegalArgumentException | IllegalStateException e) {
            throw new IOException("Failed to parse single message metadata in batch at index "
                    + index + " of " + batchSize, e);
        }

        int singleMessagePayloadSize = singleMessageMetadata.getPayloadSize();
        if (singleMessagePayloadSize < 0 || singleMessagePayloadSize > uncompressedPayload.readableBytes()) {
            throw new IOException("Invalid single message payload size in batch: payloadSize="
                    + singleMessagePayloadSize + ", readableBytes=" + uncompressedPayload.readableBytes()
                    + ", index=" + index + ", batchSize=" + batchSize);
        }

        int readerIndex = uncompressedPayload.readerIndex();
        ByteBuf singleMessagePayload = uncompressedPayload.retainedSlice(readerIndex, singleMessagePayloadSize);

        // reader now points to beginning of payload read; so move it past message payload just read
        if (index < batchSize) {
            uncompressedPayload.readerIndex(readerIndex + singleMessagePayloadSize);
        }

        return singleMessagePayload;
    }

    public static ByteBufPair serializeCommandMessageWithSize(BaseCommand cmd, ByteBuf metadataAndPayload) {
        // / Wire format
        // [TOTAL_SIZE] [CMD_SIZE][CMD] [MAGIC_NUMBER][CHECKSUM] [METADATA_SIZE][METADATA] [PAYLOAD]
        //
        // metadataAndPayload contains from magic-number to the payload included

        int cmdSize = cmd.getSerializedSize();
        int totalSize = 4 + cmdSize + metadataAndPayload.readableBytes();
        int headersSize = 4 + 4 + cmdSize;

        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.buffer(headersSize);
        try {
            headers.writeInt(totalSize); // External frame

            // Write cmd
            headers.writeInt(cmdSize);
            cmd.writeTo(headers);
            return ByteBufPair.get(headers, metadataAndPayload);
        } catch (Throwable t) {
            ReferenceCountUtil.safeRelease(headers);
            throw t;
        }
    }

    /**
     * Writes a message command and a copy of its metadata and payload into {@code out}, in the wire format of
     * {@link #serializeCommandMessageWithSize(BaseCommand, ByteBuf)}. The reader index of {@code metadataAndPayload}
     * is left unchanged, and its reference count too, since its bytes are copied.
     */
    public static void serializeCommandMessageWithSize(BaseCommand cmd, ByteBuf metadataAndPayload, ByteBuf out) {
        int payloadSize = metadataAndPayload.readableBytes();
        serializeCommandMessageHeaderWithSize(cmd, payloadSize, out);
        copyMetadataAndPayload(metadataAndPayload, payloadSize, out);
    }

    /**
     * Writes the sizes and the command of a message frame whose metadata and payload take {@code payloadSize} bytes
     * into {@code out}, and makes room for them, which {@link #copyMetadataAndPayload} writes after it.
     */
    public static void serializeCommandMessageHeaderWithSize(BaseCommand cmd, int payloadSize, ByteBuf out) {
        int cmdSize = cmd.getSerializedSize();
        out.ensureWritable(4 + 4 + cmdSize + payloadSize);
        out.writeInt(4 + cmdSize + payloadSize); // External frame
        out.writeInt(cmdSize);
        cmd.writeTo(out);
    }

    /**
     * Copies {@code payloadSize} bytes from the reader index of {@code metadataAndPayload} into {@code out}, leaving
     * the reader index and the reference count of {@code metadataAndPayload} unchanged.
     */
    public static void copyMetadataAndPayload(ByteBuf metadataAndPayload, int payloadSize, ByteBuf out) {
        // out.writeBytes isn't used, since it has a performance issue with the adaptive allocator until
        // https://github.com/netty/netty/pull/17840 has been merged: an adaptive buffer copies from a buffer of
        // another kind, such as a slice of a cached entry, through NIO buffer views that it allocates for each copy
        metadataAndPayload.getBytes(metadataAndPayload.readerIndex(), out, out.writerIndex(), payloadSize);
        out.writerIndex(out.writerIndex() + payloadSize);
    }

    public static MessageMetadata peekMessageMetadata(ByteBuf metadataAndPayload, String subscription,
            long consumerId) {
        // save the reader index and restore after parsing
        int readerIdx = metadataAndPayload.readerIndex();
        try {
            MessageMetadata metadata = parseMessageMetadata(metadataAndPayload);
            return metadata;
        } catch (Throwable t) {
            log.error().attr("subscription", subscription).attr("consumerId", consumerId).exception(t)
                    .log("Failed to parse message metadata");
            return null;
        } finally {
            metadataAndPayload.readerIndex(readerIdx);
        }
    }

    public static void peekMessageMetadata(ByteBuf metadataAndPayload, MessageMetadata msgMetadata) {
        // save the reader index and restore after parsing
        int readerIdx = metadataAndPayload.readerIndex();
        try {
            parseMessageMetadata(metadataAndPayload, msgMetadata);
        } finally {
            metadataAndPayload.readerIndex(readerIdx);
        }
    }

    /**
     * Peek the message metadata from the buffer and return a deep copy of the metadata.
     *
     * If you want to hold multiple {@link MessageMetadata} instances from multiple buffers, you must call this method
     * rather than {@link Commands#peekMessageMetadata(ByteBuf, String, long)}, which returns a thread local reference,
     * see {@link Commands#LOCAL_MESSAGE_METADATA}.
     */
    public static MessageMetadata peekAndCopyMessageMetadata(
            ByteBuf metadataAndPayload, String subscription, long consumerId) {
        final MessageMetadata metadata = new MessageMetadata();
        try {
            peekMessageMetadata(metadataAndPayload, metadata);
        } catch (Throwable t) {
            log.error().attr("subscription", subscription).attr("consumerId", consumerId).exception(t)
                    .log("Failed to parse message metadata");
            return null;
        }
        return metadata;
    }

    public static final byte[] NONE_KEY = "NONE_KEY".getBytes(StandardCharsets.UTF_8);

    public static byte[] peekStickyKey(ByteBuf metadataAndPayload, String topic, String subscription) {
        int readerIdx = metadataAndPayload.readerIndex();
        try {
            MessageMetadata metadata = parseMessageMetadata(metadataAndPayload);
            return resolveStickyKey(metadata);
        } catch (Throwable t) {
            log.error().attr("topic", topic).attr("subscription", subscription).exception(t)
                    .log("Failed to peek sticky key from the message metadata");
            return NONE_KEY;
        } finally {
            metadataAndPayload.readerIndex(readerIdx);
        }
    }

    /**
     * The key that Key_Shared dispatch hashes: the ordering key, else the partition key, decoded when it is Base64,
     * else the producer name and sequence ID. {@link #resolveStickyKeyHash(MessageMetadata)} hashes the same key, so a
     * change to the priority here changes it there too.
     */
    public static byte[] resolveStickyKey(MessageMetadata metadata) {
        byte[] stickyKey;
        if (metadata.hasOrderingKey()) {
            stickyKey = metadata.getOrderingKey();
        } else if (metadata.hasPartitionKey()) {
            if (metadata.isPartitionKeyB64Encoded()) {
                stickyKey = Base64.getDecoder().decode(metadata.getPartitionKey());
            } else {
                stickyKey = metadata.getPartitionKey().getBytes(StandardCharsets.UTF_8);
            }
        } else if (metadata.hasProducerName() && metadata.hasSequenceId()) {
            String fallbackKey = metadata.getProducerName() + "-" + metadata.getSequenceId();
            stickyKey = fallbackKey.getBytes(StandardCharsets.UTF_8);
        } else {
            stickyKey = NONE_KEY;
        }
        return stickyKey;
    }

    /**
     * {@link Murmur3_32Hash#makeHash(byte[])} of {@link #resolveStickyKey(MessageMetadata)}, which hashes the key where
     * it is: an ordering key in the metadata's buffer, and a partition key from its string, decoding a Base64 key and
     * encoding a plain one to UTF-8 as it hashes them. It follows resolveStickyKey's priority of the keys, and leaves
     * the other keys to it.
     */
    public static int resolveStickyKeyHash(MessageMetadata metadata) {
        if (metadata.hasOrderingKey()) {
            return Murmur3_32Hash.makeHash(metadata.getOrderingKeySlice());
        } else if (metadata.hasPartitionKey()) {
            if (metadata.isPartitionKeyB64Encoded()) {
                return Murmur3_32Hash.makeHashBase64(metadata.getPartitionKey());
            }
            return Murmur3_32Hash.makeHashUtf8(metadata.getPartitionKey());
        }
        return Murmur3_32Hash.getInstance().makeHash(resolveStickyKey(metadata));
    }

    public static int getCurrentProtocolVersion() {
        return CURRENT_PROTOCOL_VERSION;
    }

    /**
     * Definition of possible checksum types.
     */
    public enum ChecksumType {
        Crc32c,
        None;
    }

    public static boolean peerSupportsGetLastMessageId(int peerVersion) {
        return peerVersion >= ProtocolVersion.v12.getValue();
    }

    public static boolean peerSupportsActiveConsumerListener(int peerVersion) {
        return peerVersion >= ProtocolVersion.v12.getValue();
    }

    public static boolean peerSupportsMultiMessageAcknowledgment(int peerVersion) {
        return peerVersion >= ProtocolVersion.v12.getValue();
    }

    public static boolean peerSupportJsonSchemaAvroFormat(int peerVersion) {
        return peerVersion >= ProtocolVersion.v13.getValue();
    }

    public static boolean peerSupportsGetOrCreateSchema(int peerVersion) {
        return peerVersion >= ProtocolVersion.v15.getValue();
    }

    public static boolean peerSupportsAckReceipt(int peerVersion) {
        return peerVersion >= ProtocolVersion.v17.getValue();
    }

    public static boolean peerSupportsCarryAutoConsumeSchemaToBroker(int peerVersion) {
        return peerVersion >= ProtocolVersion.v21.getValue();
    }

    private static org.apache.pulsar.common.api.proto.ProducerAccessMode convertProducerAccessMode(
            ProducerAccessMode accessMode) {
        switch (accessMode) {
        case Exclusive:
            return org.apache.pulsar.common.api.proto.ProducerAccessMode.Exclusive;
        case Shared:
            return org.apache.pulsar.common.api.proto.ProducerAccessMode.Shared;
        case WaitForExclusive:
            return org.apache.pulsar.common.api.proto.ProducerAccessMode.WaitForExclusive;
        case ExclusiveWithFencing:
            return org.apache.pulsar.common.api.proto.ProducerAccessMode.ExclusiveWithFencing;
        default:
            throw new IllegalArgumentException("Unknown access mode: " + accessMode);
        }
    }

    public static ProducerAccessMode convertProducerAccessMode(
            org.apache.pulsar.common.api.proto.ProducerAccessMode accessMode) {
        switch (accessMode) {
        case Exclusive:
            return ProducerAccessMode.Exclusive;
        case Shared:
            return ProducerAccessMode.Shared;
        case WaitForExclusive:
            return ProducerAccessMode.WaitForExclusive;
        case ExclusiveWithFencing:
            return ProducerAccessMode.ExclusiveWithFencing;
        default:
            throw new IllegalArgumentException("Unknown access mode: " + accessMode);
        }
    }

    public static boolean peerSupportsBrokerMetadata(int peerVersion) {
        return peerVersion >= ProtocolVersion.v16.getValue();
    }
}
