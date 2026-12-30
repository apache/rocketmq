/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.rocketmq.proxy.grpc.v2.client;

import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.FilterExpression;
import apache.rocketmq.v2.HeartbeatRequest;
import apache.rocketmq.v2.HeartbeatResponse;
import apache.rocketmq.v2.NotifyClientTerminationRequest;
import apache.rocketmq.v2.NotifyClientTerminationResponse;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Status;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SubscriptionEntry;
import apache.rocketmq.v2.SyncLiteSubscriptionRequest;
import apache.rocketmq.v2.SyncLiteSubscriptionResponse;
import apache.rocketmq.v2.TelemetryCommand;
import apache.rocketmq.v2.ThreadStackTrace;
import apache.rocketmq.v2.VerifyMessageResult;
import com.google.common.collect.ImmutableSet;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupEvent;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.broker.client.ConsumerIdsChangeListener;
import org.apache.rocketmq.broker.client.ProducerChangeListener;
import org.apache.rocketmq.broker.client.ProducerGroupEvent;
import org.apache.rocketmq.common.MQVersion;
import org.apache.rocketmq.common.attribute.TopicMessageType;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.lite.LiteSubscriptionAction;
import org.apache.rocketmq.common.lite.LiteSubscriptionDTO;
import org.apache.rocketmq.common.lite.OffsetOption;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity;
import org.apache.rocketmq.proxy.grpc.v2.ContextStreamObserver;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcChannelManager;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel.LocalConsumerRegistration;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcClientSettingsManager;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcConverter;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcProxyException;
import org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.apache.rocketmq.proxy.processor.channel.ChannelProtocolType;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayResult;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.CMResult;
import org.apache.rocketmq.remoting.protocol.body.ConsumeMessageDirectlyResult;
import org.apache.rocketmq.remoting.protocol.body.ConsumerRunningInfo;
import org.apache.rocketmq.remoting.protocol.filter.FilterAPI;
import org.apache.rocketmq.remoting.protocol.heartbeat.ConsumeType;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;

public class ClientActivity extends AbstractMessagingActivity {

    private static final Logger log = LoggerFactory.getLogger(LoggerName.PROXY_LOGGER_NAME);

    private final Set<Termination> terminations = ConcurrentHashMap.newKeySet();

    public ClientActivity(MessagingProcessor messagingProcessor,
        GrpcClientSettingsManager grpcClientSettingsManager,
        GrpcChannelManager grpcChannelManager) {
        super(messagingProcessor, grpcClientSettingsManager, grpcChannelManager);
        this.init();
    }

    protected void init() {
        this.messagingProcessor.registerConsumerListener(new ConsumerIdsChangeListenerImpl());
        this.messagingProcessor.registerProducerListener(new ProducerChangeListenerImpl());
    }

    private static String requireSessionKey(ProxyContext ctx) {
        if (StringUtils.isBlank(ctx.getSessionKey())) {
            throw new GrpcProxyException(Code.CLIENT_ID_REQUIRED, "client id cannot be empty");
        }
        return ctx.getSessionKey();
    }

    protected String consumerInstance(ProxyContext ctx) {
        return null;
    }

    protected String consumerConnection(ProxyContext ctx) {
        return ctx.getRemoteAddress();
    }

    private static boolean ordinaryConsumer(ClientType type) {
        return type == ClientType.PUSH_CONSUMER || type == ClientType.SIMPLE_CONSUMER;
    }

    private static Settings consumerSettings(Resource group, ClientType type) {
        return Settings.newBuilder().setClientType(type)
            .setSubscription(Subscription.newBuilder().setGroup(group)).build();
    }

    // A heartbeat authorizes the group only. Defer membership until an authorized receive.
    private boolean rememberHeartbeat(ProxyContext ctx, HeartbeatRequest request, LocalConsumerRegistration previous) {
        String key = ctx.getSessionKey();
        String connection = consumerConnection(ctx);
        if (!ordinaryConsumer(request.getClientType()) || StringUtils.isBlank(connection)
            || StringUtils.isBlank(request.getGroup().getName())) {
            return false;
        }
        if (previous != null && (previous.type != request.getClientType()
            || !previous.group.equals(request.getGroup().getName()) || previous.connection.equals(connection))) {
            return false;
        }
        validateConsumerGroup(request.getGroup());
        synchronized (GrpcChannelManager.sessionLock(key)) {
            if (grpcClientSettingsManager.getStoredClientSettings(key) != null) {
                return false;
            }
            GrpcClientChannel channel = previous == null ? grpcChannelManager.createChannel(ctx, ctx.getClientID())
                : grpcChannelManager.getChannel(key);
            if (channel == null || channel.getRegistration() != previous || channel.isOpen()) {
                return false;
            }
            if (previous != null && previous.registered) {
                previous.rememberReconnect(connection);
                return true;
            }
            LocalConsumerRegistration pending = new LocalConsumerRegistration(request.getGroup().getName(),
                request.getClientType(), connection);
            pending.heartbeat = true;
            channel.registerLocalConsumer(pending);
            grpcChannelManager.expirePending(channel, pending);
            return false;
        }
    }

    public void prepareReceive(ProxyContext ctx, ReceiveMessageRequest request) {
        String key = ctx.getSessionKey();
        if (StringUtils.isBlank(key) || grpcClientSettingsManager.getStoredClientSettings(key) != null) {
            return;
        }
        String connection = consumerConnection(ctx);
        if (StringUtils.isBlank(connection)) {
            return;
        }
        Resource group = request.getGroup();
        Resource topic = request.getMessageQueue().getTopic();
        validateTopicAndConsumerGroup(topic, group);
        GrpcClientChannel channel = grpcChannelManager.getChannel(key);
        Object registration = channel == null ? null : channel.getRegistration();
        if (registration != null && !(registration instanceof LocalConsumerRegistration)) {
            return;
        }
        LocalConsumerRegistration previous = (LocalConsumerRegistration) registration;
        if (previous != null && !previous.group.equals(group.getName())) {
            return;
        }
        LocalConsumerRegistration local = previous;
        boolean reconnect = previous != null && !connection.equals(previous.connection);
        if (reconnect) {
            local = new LocalConsumerRegistration(previous.group, previous.type, connection);
            local.heartbeat = previous.hasPendingHeartbeat(connection);
        }
        ConsumerGroupInfo members = null;
        ClientChannelInfo source = null;
        String snapshot = null;
        com.google.protobuf.Duration requestTimeout = null;
        if (local == null || !local.heartbeat || !request.hasLongPollingTimeout()) {
            members = messagingProcessor.getConsumerGroupInfo(ctx, group.getName());
            source = remoteConsumer(ctx, members);
            if (source == null) {
                return;
            }
            RemoteChannel remote = (RemoteChannel) source.getChannel();
            snapshot = remote.getChannelExtendAttribute();
            Settings settings = GrpcClientChannel.parseChannelExtendAttribute(remote);
            if (settings == null || !ordinaryConsumer(settings.getClientType())
                || !members.getGroupName().equals(settings.getSubscription().getGroup().getName())
                || settings.getSubscription().getSubscriptionsList().stream().noneMatch(e -> topic.getName().equals(e.getTopic().getName()))
                || (local != null && local.type != settings.getClientType())) {
                return;
            }
            if (!request.hasLongPollingTimeout()) {
                if (!settings.hasRequestTimeout()) {
                    return;
                }
                requestTimeout = settings.getRequestTimeout();
            }
            if (local == null) {
                local = new LocalConsumerRegistration(group.getName(), settings.getClientType(), connection);
            }
        }
        SubscriptionGroupConfig config = messagingProcessor.getSubscriptionGroupConfig(ctx, group.getName());
        if (config == null || StringUtils.isNotBlank(config.getLiteBindTopic())) {
            return;
        }
        Settings settings = consumerSettings(group, local.type);
        if (requestTimeout != null) {
            settings = settings.toBuilder().setRequestTimeout(requestTimeout).build();
        }
        Consumer<ClientChannelInfo> register = local.registered ? null : prepareConsumer(ctx, group, settings, false);
        if (source != null && members != messagingProcessor.getConsumerGroupInfo(ctx, group.getName())) {
            return;
        }
        synchronized (GrpcChannelManager.sessionLock(key)) {
            if (source == null && reconnect && !previous.hasPendingHeartbeat(connection)
                || source != null && (source != remoteConsumer(ctx, members)
                    || !Objects.equals(snapshot, ((RemoteChannel) source.getChannel()).getChannelExtendAttribute()))) {
                return;
            }
            if (!isCurrentSession(key, channel, registration, null)) {
                // A parallel receive may already have registered this connection.
                GrpcClientChannel current = grpcChannelManager.getChannel(key);
                Object active = current == null ? null : current.getRegistration();
                if (!(active instanceof LocalConsumerRegistration) || (channel != null && channel != current)
                    || grpcClientSettingsManager.getStoredClientSettings(key) != null) {
                    return;
                }
                LocalConsumerRegistration winner = (LocalConsumerRegistration) active;
                if (!winner.registered || !winner.connection.equals(connection)
                    || !winner.group.equals(local.group) || winner.type != local.type) {
                    return;
                }
            } else if (!local.registered) {
                registerChannel(ctx, register, local).registerLocalConsumer(local);
                local.registered = true;
            }
            GrpcClientSettingsManager.setReceiveSettings(ctx, settings, config);
        }
    }

    private ClientChannelInfo remoteConsumer(ProxyContext ctx, ConsumerGroupInfo members) {
        if (members == null) {
            return null;
        }
        String instance = consumerInstance(ctx);
        AuthConfig authConfig = ConfigurationManager.getAuthConfig();
        boolean aclDisabled = instance == null && ctx.getClientID().equals(ctx.getSessionKey())
            && authConfig != null && !authConfig.isAuthenticationEnabled() && !authConfig.isAuthorizationEnabled();
        String hash = aclDisabled ? null : GrpcClientChannel.sessionKeyHash(ctx.getSessionKey());
        long cutoff = System.currentTimeMillis() - ConfigurationManager.getProxyConfig().getChannelExpiredTimeout();
        ClientChannelInfo match = null;
        for (ClientChannelInfo info : members.getChannelInfoTable().values()) {
            if (!(info.getChannel() instanceof RemoteChannel) || !ctx.getClientID().equals(info.getClientId())
                || info.getLastUpdateTimestamp() < cutoff) {
                continue;
            }
            RemoteChannel remote = (RemoteChannel) info.getChannel();
            if (remote.getType() != ChannelProtocolType.GRPC_V2 || (!aclDisabled && remote.getSessionId() == null)
                || !Objects.equals(hash, remote.getSessionKeyHash())
                || !Objects.equals(instance, remote.getInstanceId())) {
                continue;
            }
            if (match != null) {
                return null;
            }
            match = info;
        }
        return match;
    }

    public CompletableFuture<HeartbeatResponse> heartbeat(ProxyContext ctx, HeartbeatRequest request) {
        CompletableFuture<HeartbeatResponse> future = new CompletableFuture<>();
        try {
            String key = requireSessionKey(ctx);
            GrpcClientChannel channel = grpcChannelManager.getChannel(key);
            Object registration = channel == null ? null : channel.getRegistration();
            Settings stored = grpcClientSettingsManager.getStoredClientSettings(key);
            Settings clientSettings = stored;
            LocalConsumerRegistration local = registration instanceof LocalConsumerRegistration
                ? (LocalConsumerRegistration) registration : null;
            if (stored == null && local != null && local.registered && local.type == request.getClientType()
                && local.group.equals(request.getGroup().getName()) && local.connection.equals(consumerConnection(ctx))) {
                clientSettings = consumerSettings(request.getGroup(), local.type);
            }
            if (clientSettings == null || registration == null) {
                boolean registeredReconnect = stored == null && (registration == null || local != null)
                    && rememberHeartbeat(ctx, request, local);
                // A producer with no topics can complete Settings without registering a channel.
                boolean emptyProducer = clientSettings != null && clientSettings.getClientType() == ClientType.PRODUCER
                    && clientSettings.hasPublishing() && clientSettings.getPublishing().getTopicsCount() == 0;
                future.complete(HeartbeatResponse.newBuilder()
                    .setStatus(emptyProducer || registeredReconnect ? ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name())
                        : ResponseBuilder.getInstance().buildStatus(Code.UNRECOGNIZED_CLIENT_TYPE, "cannot find client settings for this client"))
                    .build());
                return future;
            }
            List<String> transactionTopics = new ArrayList<>();
            Consumer<ClientChannelInfo> register;
            switch (clientSettings.getClientType()) {
                case PRODUCER:
                    register = prepareProducers(ctx, clientSettings.getPublishing().getTopicsList(), transactionTopics);
                    break;
                case PUSH_CONSUMER:
                case LITE_PUSH_CONSUMER:
                case SIMPLE_CONSUMER:
                case LITE_SIMPLE_CONSUMER:
                    register = prepareConsumer(ctx, request.getGroup(), clientSettings, false);
                    break;
                default: {
                    future.complete(HeartbeatResponse.newBuilder()
                        .setStatus(ResponseBuilder.getInstance().buildStatus(Code.UNRECOGNIZED_CLIENT_TYPE, clientSettings.getClientType().name()))
                        .build());
                    return future;
                }
            }
            boolean current;
            synchronized (GrpcChannelManager.sessionLock(key)) {
                current = isCurrentSession(key, channel, registration, stored);
                if (current) {
                    registerChannel(ctx, register, registration);
                    if (registration instanceof LocalConsumerRegistration) {
                        ((LocalConsumerRegistration) registration).heartbeat = true;
                    }
                }
            }
            if (current) {
                subscribeTransactions(ctx, transactionTopics);
            }
            future.complete(HeartbeatResponse.newBuilder()
                .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
                .build());
            return future;
        } catch (Throwable t) {
            future.completeExceptionally(t);
        }
        return future;
    }

    private boolean isCurrentSession(String key, GrpcClientChannel channel, Object registration, Settings stored) {
        return channel == grpcChannelManager.getChannel(key)
            && (channel == null || registration == channel.getRegistration())
            && stored == grpcClientSettingsManager.getStoredClientSettings(key);
    }

    public CompletableFuture<NotifyClientTerminationResponse> notifyClientTermination(ProxyContext ctx,
        NotifyClientTerminationRequest request) {
        CompletableFuture<NotifyClientTerminationResponse> future = new CompletableFuture<>();
        Termination acquired = null;
        try {
            String key = requireSessionKey(ctx);
            GrpcClientChannel channel = grpcChannelManager.getChannel(key);
            Object registration = channel == null ? null : channel.getRegistration();
            Settings stored = grpcClientSettingsManager.getStoredClientSettings(key);
            Settings clientSettings = null;
            if (stored == null && registration instanceof LocalConsumerRegistration) {
                LocalConsumerRegistration local = (LocalConsumerRegistration) registration;
                if (local.group.equals(request.getGroup().getName()) && Objects.equals(local.connection, consumerConnection(ctx))) {
                    clientSettings = consumerSettings(request.getGroup(), local.type);
                }
            }
            Termination attempt = new Termination(key, channel, registration, stored);
            if ((stored != null || clientSettings != null) && terminations.add(attempt)) {
                acquired = attempt;
                if (stored != null) {
                    clientSettings = grpcClientSettingsManager.getRawClientSettings(key);
                } else if (grpcChannelManager.getChannel(key) == null) {
                    clientSettings = null;
                }
            }
            if (acquired == null || clientSettings == null) {
                future.complete(NotifyClientTerminationResponse.newBuilder()
                    .setStatus(ResponseBuilder.getInstance().buildStatus(Code.UNRECOGNIZED_CLIENT_TYPE, "cannot find client settings for this client"))
                    .build());
                return future;
            }

            Settings terminating = clientSettings;
            Consumer<ClientChannelInfo> unregister;
            Supplier<CompletableFuture<Void>> sendRemoval = null;
            switch (clientSettings.getClientType()) {
                case PRODUCER:
                    unregister = info -> {
                        for (Resource topic : terminating.getPublishing().getTopicsList()) {
                            messagingProcessor.unRegisterProducer(ctx, topic.getName(), info);
                        }
                    };
                    break;
                case PUSH_CONSUMER:
                case LITE_PUSH_CONSUMER:
                case SIMPLE_CONSUMER:
                case LITE_SIMPLE_CONSUMER:
                    validateConsumerGroup(request.getGroup());
                    String consumerGroup = request.getGroup().getName();
                    ProxyContext prepared = prepareConsumerTermination(ctx, consumerGroup);
                    unregister = info -> messagingProcessor.unRegisterConsumer(prepared, consumerGroup, info);
                    LiteSubscriptionDTO removal = GrpcClientSettingsManager.buildLiteRemoval(ctx.getClientID(), terminating);
                    if (channel != null && removal != null) {
                        try {
                            prepareLiteTermination(prepared, removal);
                            sendRemoval = messagingProcessor.prepareLiteSubscriptionRemoval(prepared, removal,
                                Duration.ofSeconds(2).toMillis());
                        } catch (Exception e) {
                            log.warn("Failed to prepare Lite removal, clientId={}", ctx.getClientID(), e);
                        }
                    }
                    break;
                default:
                    future.complete(NotifyClientTerminationResponse.newBuilder()
                        .setStatus(ResponseBuilder.getInstance().buildStatus(Code.UNRECOGNIZED_CLIENT_TYPE, clientSettings.getClientType().name()))
                        .build());
                    return future;
            }
            LanguageCode languageCode = LanguageCode.valueOf(ctx.getLanguage());
            CompletableFuture<Void> removalResult = null;
            synchronized (GrpcChannelManager.sessionLock(key)) {
                if (isCurrentSession(key, channel, registration, stored)) {
                    grpcClientSettingsManager.removeClientSettings(key);
                    if (channel != null && grpcChannelManager.removeChannel(key, channel)) {
                        unregister.accept(new ClientChannelInfo(channel, ctx.getClientID(), languageCode,
                            MQVersion.Version.V5_0_0.ordinal(), registration));
                        if (sendRemoval != null) {
                            try {
                                removalResult = sendRemoval.get();
                            } catch (RuntimeException e) {
                                log.error("offlineClientLiteSubscription error, clientId:{}", ctx.getClientID(), e);
                            }
                        }
                    }
                }
            }
            if (removalResult != null) {
                String clientId = ctx.getClientID();
                String topic = terminating.getSubscription().getSubscriptions(0).getTopic().getName();
                String group = terminating.getSubscription().getGroup().getName();
                log.info("offlineClientLiteSubscription, topic:{}, group:{}, clientId:{}", topic, group, clientId);
                removalResult.whenComplete((ignored, error) -> {
                    if (error != null) {
                        log.error("offlineClientLiteSubscription failed, topic:{}, group:{}, clientId:{}",
                            topic, group, clientId, error);
                    }
                });
            }
            future.complete(NotifyClientTerminationResponse.newBuilder()
                .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
                .build());
        } catch (Throwable t) {
            future.completeExceptionally(t);
        } finally {
            if (acquired != null) {
                terminations.remove(acquired);
            }
        }
        return future;
    }

    // Reconnects can reuse a channel, and a stream can replace its Settings with an equal message.
    private static final class Termination {
        private final String key;
        private final GrpcClientChannel channel;
        private final Object registration;
        private final Settings stored;

        private Termination(String key, GrpcClientChannel channel, Object registration, Settings stored) {
            this.key = key;
            this.channel = channel;
            this.registration = registration;
            this.stored = stored;
        }

        @Override
        public int hashCode() {
            return key.hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof Termination)) {
                return false;
            }
            Termination other = (Termination) obj;
            return key.equals(other.key) && channel == other.channel
                && registration == other.registration && stored == other.stored;
        }
    }

    protected ProxyContext prepareConsumerTermination(ProxyContext ctx, String consumerGroup) {
        return ctx;
    }

    protected void prepareLiteTermination(ProxyContext ctx, LiteSubscriptionDTO removal) {
    }

    public CompletableFuture<SyncLiteSubscriptionResponse> syncLiteSubscription(ProxyContext ctx,
        SyncLiteSubscriptionRequest request) {
        try {
            validateTopicAndConsumerGroup(request.getTopic(), request.getGroup());

            final LiteSubscriptionAction action = toLiteAction(request.getAction());
            final Set<String> liteTopicSet = ImmutableSet.copyOf(request.getLiteTopicSetList());
            if (LiteSubscriptionAction.PARTIAL_ADD == action) {
                for (String liteTopic : liteTopicSet) {
                    validateLiteTopic(liteTopic);
                }
            }

            final String group = request.getGroup().getName();
            final String topic = request.getTopic().getName();
            LiteSubscriptionDTO liteSubscriptionDTO = new LiteSubscriptionDTO()
                .setAction(action)
                .setClientId(ctx.getClientID())
                .setGroup(group)
                .setTopic(topic)
                .setLiteTopicSet(liteTopicSet)
                .setVersion(request.getVersion());

            if (LiteSubscriptionAction.PARTIAL_ADD == action) {
                if (request.hasOffsetOption()) {
                    liteSubscriptionDTO.setOffsetOption(toOffsetOption(request.getOffsetOption()));
                }
            }

            return this.messagingProcessor
                .syncLiteSubscription(ctx, liteSubscriptionDTO, Duration.ofSeconds(2).toMillis())
                .thenApply(v ->
                    SyncLiteSubscriptionResponse
                        .newBuilder()
                        .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, null))
                        .build()
                );
        } catch (Throwable t) {
            CompletableFuture<SyncLiteSubscriptionResponse> future = new CompletableFuture<>();
            future.completeExceptionally(t);
            return future;
        }
    }

    private static OffsetOption toOffsetOption(apache.rocketmq.v2.OffsetOption gRpcOffsetOption) {
        OffsetOption offsetOption = new OffsetOption();
        switch (gRpcOffsetOption.getOffsetTypeCase()) {
            case POLICY:
                offsetOption.setType(OffsetOption.Type.POLICY);
                offsetOption.setValue(toOffsetPolicy(gRpcOffsetOption.getPolicy()));
                break;
            case OFFSET:
                offsetOption.setType(OffsetOption.Type.OFFSET);
                offsetOption.setValue(gRpcOffsetOption.getOffset());
                break;
            case TAIL_N:
                offsetOption.setType(OffsetOption.Type.TAIL_N);
                offsetOption.setValue(gRpcOffsetOption.getTailN());
                break;
            case TIMESTAMP:
                offsetOption.setType(OffsetOption.Type.TIMESTAMP);
                offsetOption.setValue(gRpcOffsetOption.getTimestamp());
                break;
            default:
                throw new IllegalArgumentException("Unknown OffsetOption type: " + gRpcOffsetOption.getOffsetTypeCase());
        }
        return offsetOption;
    }

    private static long toOffsetPolicy(apache.rocketmq.v2.OffsetOption.Policy policy) {
        switch (policy) {
            case LAST:
                return OffsetOption.POLICY_LAST_VALUE;
            case MIN:
                return OffsetOption.POLICY_MIN_VALUE;
            case MAX:
                return OffsetOption.POLICY_MAX_VALUE;
        }
        throw new IllegalArgumentException("Unknown OffsetOption.Policy value: " + policy);
    }

    public ContextStreamObserver<TelemetryCommand> telemetry(StreamObserver<TelemetryCommand> responseObserver) {
        return new ContextStreamObserver<TelemetryCommand>() {
            private final Object registration = new Object();
            private volatile ProxyContext proxyCtx;
            private volatile boolean closed;
            private final Object frameLock = new Object();

            @Override
            public boolean isClosed() {
                return closed;
            }

            @Override
            public void onNext(ProxyContext ctx, TelemetryCommand request) {
                // Serialize incoming frames without holding the close monitor during metadata lookups.
                synchronized (frameLock) {
                    if (closed) {
                        return;
                    }
                    try {
                        switch (request.getCommandCase()) {
                            case SETTINGS:
                                applySettings(ctx, request);
                                break;
                            case THREAD_STACK_TRACE:
                                reportThreadStackTrace(ctx, request.getStatus(), request.getThreadStackTrace());
                                break;
                            case VERIFY_MESSAGE_RESULT:
                                reportVerifyMessageResult(ctx, request.getStatus(), request.getVerifyMessageResult());
                                break;
                            default:
                                break;
                        }
                    } catch (Throwable t) {
                        synchronized (this) {
                            if (!closed) {
                                close(null);
                                processTelemetryException(request, t, responseObserver);
                            }
                        }
                    }
                }
            }

            private void applySettings(ProxyContext ctx, TelemetryCommand request) {
                Settings settings = request.getSettings();
                List<String> transactionTopics = new ArrayList<>();
                Consumer<ClientChannelInfo> register;
                switch (settings.getPubSubCase()) {
                    case PUBLISHING:
                        register = prepareProducers(ctx, settings.getPublishing().getTopicsList(), transactionTopics);
                        break;
                    case SUBSCRIPTION:
                        register = prepareConsumer(ctx, settings.getSubscription().getGroup(), settings, true);
                        break;
                    default:
                        synchronized (this) {
                            if (!closed) {
                                close(null);
                                responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT
                                    .withDescription("there is no publishing or subscription data in settings")
                                    .asRuntimeException());
                            }
                        }
                        return;
                }
                Settings prepared = grpcClientSettingsManager.prepareClientSettings(ctx, settings);
                TelemetryCommand command = processClientSettings(ctx, request.toBuilder().setSettings(prepared).build());
                String key = ctx.getSessionKey();
                // A dropped topic can expire after this stream has published new Settings.
                Object binding = settings.hasPublishing() ? new Object() : registration;
                GrpcClientChannel channel;
                synchronized (this) {
                    if (closed) {
                        return;
                    }
                    synchronized (GrpcChannelManager.sessionLock(key)) {
                        proxyCtx = ctx;
                        channel = registerChannel(ctx, register, binding);
                        grpcClientSettingsManager.storeClientSettings(key, prepared);
                        if (channel == null) {
                            responseObserver.onNext(command);
                            return;
                        }
                        channel.setClientObserver(responseObserver, ctx.getSessionPrincipal(), ctx, binding);
                        if (transactionTopics.isEmpty()) {
                            channel.writeTelemetryCommand(command);
                            return;
                        }
                    }
                }
                subscribeTransactions(ctx, transactionTopics);
                synchronized (GrpcChannelManager.sessionLock(key)) {
                    if (!closed && isCurrentSession(key, channel, binding, prepared)) {
                        channel.writeTelemetryCommand(command);
                    }
                }
            }

            @Override
            public synchronized void onError(Throwable t) {
                if (!closed) {
                    log.error("telemetry on error", t);
                    close(t);
                }
            }

            @Override
            public synchronized void onCompleted() {
                if (!closed) {
                    close(null);
                    responseObserver.onCompleted();
                }
            }

            private void close(Throwable error) {
                if (closed) {
                    return;
                }
                closed = true;
                if (proxyCtx == null || StringUtils.isBlank(proxyCtx.getSessionKey())) {
                    return;
                }
                String key = proxyCtx.getSessionKey();
                GrpcClientChannel channel;
                Settings stored;
                synchronized (GrpcChannelManager.sessionLock(key)) {
                    channel = grpcChannelManager.getChannel(key);
                    if (channel == null || !channel.tryClearClientObserver(responseObserver) || error == null) {
                        return;
                    }
                    stored = grpcClientSettingsManager.getStoredClientSettings(key);
                }
                handleGrpcCancel(proxyCtx, error, channel, registration, stored);
            }
        };
    }

    private static LiteSubscriptionAction toLiteAction(apache.rocketmq.v2.LiteSubscriptionAction gRpcAction) {
        switch (gRpcAction) {
            case PARTIAL_ADD:
                return LiteSubscriptionAction.PARTIAL_ADD;
            case PARTIAL_REMOVE:
                return LiteSubscriptionAction.PARTIAL_REMOVE;
            case COMPLETE_ADD:
                return LiteSubscriptionAction.COMPLETE_ADD;
            case COMPLETE_REMOVE:
                return LiteSubscriptionAction.COMPLETE_REMOVE;
        }
        throw new IllegalArgumentException("unknown LiteSubscriptionAction: " + gRpcAction);
    }

    private void handleGrpcCancel(ProxyContext ctx, Throwable t, GrpcClientChannel channel, Object registration,
        Settings stored) {
        if (!(t instanceof StatusRuntimeException)) {
            return;
        }
        io.grpc.Status.Code code = ((StatusRuntimeException) t).getStatus().getCode();
        if (code != io.grpc.Status.Code.CANCELLED && code != io.grpc.Status.Code.UNAVAILABLE) {
            return;
        }
        String clientId = ctx.getClientID();
        log.warn("handleGrpcCancel clientId:{}", clientId);
        LiteSubscriptionDTO removal = GrpcClientSettingsManager.buildLiteRemoval(clientId, stored);
        if (removal == null) {
            return;
        }
        String key = ctx.getSessionKey();
        try {
            Supplier<CompletableFuture<Void>> send = messagingProcessor.prepareLiteSubscriptionRemoval(ctx, removal,
                Duration.ofSeconds(2).toMillis());
            CompletableFuture<Void> result;
            synchronized (GrpcChannelManager.sessionLock(key)) {
                if (!isCurrentSession(key, channel, registration, stored)) {
                    return;
                }
                result = send.get();
            }
            result.whenComplete((ignored, error) -> {
                if (error != null) {
                    log.warn("Failed to remove Lite subscriptions on cancellation, clientId={}", clientId, error);
                }
            });
        } catch (Exception e) {
            log.warn("Failed to remove Lite subscriptions on cancellation, clientId={}", clientId, e);
        }
    }

    protected void processTelemetryException(TelemetryCommand request, Throwable t,
        StreamObserver<TelemetryCommand> responseObserver) {
        StatusRuntimeException exception = io.grpc.Status.INTERNAL
            .withDescription("process client telemetryCommand failed. " + t.getMessage())
            .withCause(t)
            .asRuntimeException();
        if (t instanceof GrpcProxyException) {
            GrpcProxyException proxyException = (GrpcProxyException) t;
            if (proxyException.getCode().getNumber() < Code.INTERNAL_ERROR_VALUE &&
                proxyException.getCode().getNumber() >= Code.BAD_REQUEST_VALUE) {
                exception = io.grpc.Status.INVALID_ARGUMENT
                    .withDescription("process client telemetryCommand failed. " + t.getMessage())
                    .withCause(t)
                    .asRuntimeException();
            }
        }
        if (exception.getStatus().getCode().equals(io.grpc.Status.Code.INTERNAL)) {
            log.warn("process client telemetryCommand failed. request:{}", request, t);
        }
        responseObserver.onError(exception);
    }

    protected TelemetryCommand processClientSettings(ProxyContext ctx, TelemetryCommand request) {
        return TelemetryCommand.newBuilder()
            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
            .setSettings(grpcClientSettingsManager.getClientSettings(ctx, request.getSettings()))
            .build();
    }

    private Consumer<ClientChannelInfo> prepareProducers(ProxyContext ctx, List<Resource> topics,
        List<String> transactionTopics) {
        if (topics.isEmpty()) {
            return null;
        }
        for (Resource topic : topics) {
            validateTopic(topic);
        }
        for (Resource topic : topics) {
            String name = topic.getName();
            if (TopicMessageType.TRANSACTION.equals(messagingProcessor.getMetadataService().getTopicMessageType(ctx, name))) {
                transactionTopics.add(name);
            }
        }
        return info -> {
            int registered = 0;
            try {
                for (Resource topic : topics) {
                    ClientChannelInfo topicInfo = registered == 0 ? info : new ClientChannelInfo(info.getChannel(),
                        info.getClientId(), info.getLanguage(), info.getVersion(), info.getRegistration());
                    messagingProcessor.registerProducer(ctx, topic.getName(), topicInfo);
                    registered++;
                }
            } catch (RuntimeException failure) {
                restoreProducers(ctx, info, topics.subList(0, registered));
                throw failure;
            }
        };
    }

    private void subscribeTransactions(ProxyContext ctx, List<String> transactionTopics) {
        for (String name : transactionTopics) {
            messagingProcessor.addTransactionSubscription(ctx, name, name);
        }
    }

    private void restoreProducers(ProxyContext ctx, ClientChannelInfo info, List<Resource> registered) {
        if (registered.isEmpty()) {
            return;
        }
        GrpcClientChannel channel = (GrpcClientChannel) info.getChannel();
        Settings previous = grpcClientSettingsManager.getRawClientSettings(ctx.getSessionKey());
        Set<String> previousTopics = new HashSet<>();
        if (previous != null) {
            previous.getPublishing().getTopicsList().forEach(topic -> previousTopics.add(topic.getName()));
        }
        Set<String> replaced = new HashSet<>();
        for (Resource topic : registered) {
            if (previousTopics.contains(topic.getName())) {
                replaced.add(topic.getName());
            } else {
                messagingProcessor.unRegisterProducer(ctx, topic.getName(), info);
            }
        }
        // Unregistering a new topic also removes the shared clientId index. Restore old entries last.
        if (replaced.isEmpty() && !previousTopics.isEmpty()) {
            replaced.add(previousTopics.iterator().next());
        }
        for (String topic : replaced) {
            messagingProcessor.registerProducer(ctx, topic, new ClientChannelInfo(channel,
                info.getClientId(), info.getLanguage(), info.getVersion(), channel.getRegistration()));
        }
    }

    private Consumer<ClientChannelInfo> prepareConsumer(ProxyContext ctx, Resource group, Settings settings,
        boolean updateSubscription) {
        validateConsumerGroup(group);
        ClientType clientType = settings.getClientType();
        ctx.setClientType(clientType.name());
        return messagingProcessor.prepareConsumerRegistration(ctx, group.getName(), buildConsumeType(clientType),
            buildMessageModel(clientType), ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET,
            buildSubscriptionDataSet(settings.getSubscription().getSubscriptionsList()), updateSubscription);
    }

    private GrpcClientChannel registerChannel(ProxyContext ctx, Consumer<ClientChannelInfo> register, Object registration) {
        if (register == null) {
            return null;
        }
        LanguageCode languageCode = LanguageCode.valueOf(ctx.getLanguage());
        String key = ctx.getSessionKey();
        GrpcClientChannel previous = grpcChannelManager.getChannel(key);
        GrpcClientChannel channel = grpcChannelManager.createChannel(ctx, ctx.getClientID());
        try {
            register.accept(new ClientChannelInfo(channel, ctx.getClientID(), languageCode,
                parseClientVersion(ctx.getClientVersion()), registration));
            return channel;
        } catch (RuntimeException failure) {
            if (previous == null) {
                grpcChannelManager.removeChannel(key, channel);
            }
            throw failure;
        }
    }

    private int parseClientVersion(String clientVersionStr) {
        int clientVersion = MQVersion.CURRENT_VERSION;
        if (!StringUtils.isEmpty(clientVersionStr)) {
            try {
                String tmp = StringUtils.upperCase(clientVersionStr);
                clientVersion = MQVersion.Version.valueOf(tmp).ordinal();
            } catch (Exception ignored) {
            }
        }
        return clientVersion;
    }

    protected void reportThreadStackTrace(ProxyContext ctx, Status status, ThreadStackTrace request) {
        String nonce = request.getNonce();
        String threadStack = request.getThreadStackTrace();
        CompletableFuture<ProxyRelayResult<ConsumerRunningInfo>> responseFuture = this.grpcChannelManager.getAndRemoveResponseFuture(nonce);
        if (responseFuture != null) {
            try {
                if (status.getCode().equals(Code.OK)) {
                    ConsumerRunningInfo runningInfo = new ConsumerRunningInfo();
                    runningInfo.setJstack(threadStack);
                    responseFuture.complete(new ProxyRelayResult<>(ResponseCode.SUCCESS, "", runningInfo));
                } else if (status.getCode().equals(Code.VERIFY_FIFO_MESSAGE_UNSUPPORTED)) {
                    responseFuture.complete(new ProxyRelayResult<>(ResponseCode.NO_PERMISSION, "forbidden to verify message", null));
                } else {
                    responseFuture.complete(new ProxyRelayResult<>(ResponseCode.SYSTEM_ERROR, "verify message failed", null));
                }
            } catch (Throwable t) {
                responseFuture.completeExceptionally(t);
            }
        }
    }

    protected void reportVerifyMessageResult(ProxyContext ctx, Status status, VerifyMessageResult request) {
        String nonce = request.getNonce();
        CompletableFuture<ProxyRelayResult<ConsumeMessageDirectlyResult>> responseFuture = this.grpcChannelManager.getAndRemoveResponseFuture(nonce);
        if (responseFuture != null) {
            try {
                ConsumeMessageDirectlyResult result = this.buildConsumeMessageDirectlyResult(status, request);
                responseFuture.complete(new ProxyRelayResult<>(ResponseCode.SUCCESS, "", result));
            } catch (Throwable t) {
                responseFuture.completeExceptionally(t);
            }
        }
    }

    protected ConsumeMessageDirectlyResult buildConsumeMessageDirectlyResult(Status status,
        VerifyMessageResult request) {
        ConsumeMessageDirectlyResult consumeMessageDirectlyResult = new ConsumeMessageDirectlyResult();
        switch (status.getCode().getNumber()) {
            case Code.OK_VALUE: {
                consumeMessageDirectlyResult.setConsumeResult(CMResult.CR_SUCCESS);
                break;
            }
            case Code.FAILED_TO_CONSUME_MESSAGE_VALUE: {
                consumeMessageDirectlyResult.setConsumeResult(CMResult.CR_LATER);
                break;
            }
            case Code.MESSAGE_CORRUPTED_VALUE: {
                consumeMessageDirectlyResult.setConsumeResult(CMResult.CR_RETURN_NULL);
                break;
            }
        }
        consumeMessageDirectlyResult.setRemark("from gRPC client");
        return consumeMessageDirectlyResult;
    }

    protected ConsumeType buildConsumeType(ClientType clientType) {
        switch (clientType) {
            case SIMPLE_CONSUMER:
            case LITE_SIMPLE_CONSUMER:
                return ConsumeType.CONSUME_ACTIVELY;
            case PUSH_CONSUMER:
            case LITE_PUSH_CONSUMER:
                return ConsumeType.CONSUME_PASSIVELY;
            default:
                throw new IllegalArgumentException("Client type is not consumer, type: " + clientType);
        }
    }

    protected MessageModel buildMessageModel(ClientType clientType) {
        if (ClientType.LITE_PUSH_CONSUMER == clientType || ClientType.LITE_SIMPLE_CONSUMER == clientType) {
            return MessageModel.LITE_SELECTIVE;
        }
        return MessageModel.CLUSTERING;
    }

    protected Set<SubscriptionData> buildSubscriptionDataSet(List<SubscriptionEntry> subscriptionEntryList) {
        Set<SubscriptionData> subscriptionDataSet = new HashSet<>();
        for (SubscriptionEntry sub : subscriptionEntryList) {
            String topicName = sub.getTopic().getName();
            FilterExpression filterExpression = sub.getExpression();
            subscriptionDataSet.add(buildSubscriptionData(topicName, filterExpression));
        }
        return subscriptionDataSet;
    }

    protected SubscriptionData buildSubscriptionData(String topicName, FilterExpression filterExpression) {
        String expression = filterExpression.getExpression();
        String expressionType = GrpcConverter.getInstance().buildExpressionType(filterExpression.getType());
        try {
            return FilterAPI.build(topicName, expression, expressionType);
        } catch (Exception e) {
            throw new GrpcProxyException(Code.ILLEGAL_FILTER_EXPRESSION, "expression format is not correct", e);
        }
    }

    private boolean removeSession(ClientChannelInfo info) {
        if (!(info.getChannel() instanceof GrpcClientChannel)) {
            return false;
        }
        GrpcClientChannel channel = (GrpcClientChannel) info.getChannel();
        String key = channel.getSessionKey();
        synchronized (GrpcChannelManager.sessionLock(key)) {
            if (info.getRegistration() == channel.getRegistration() && grpcChannelManager.removeChannel(key, channel)) {
                grpcClientSettingsManager.removeClientSettings(key);
                return true;
            }
            return false;
        }
    }

    protected class ConsumerIdsChangeListenerImpl implements ConsumerIdsChangeListener {

        @Override
        public void handle(ConsumerGroupEvent event, String group, Object... args) {
            if (event == ConsumerGroupEvent.CLIENT_UNREGISTER && args != null && args.length > 0
                && args[0] instanceof ClientChannelInfo) {
                ClientChannelInfo info = (ClientChannelInfo) args[0];
                boolean removed = removeSession(info);
                if (info.getChannel() instanceof GrpcClientChannel) {
                    log.info("remove grpc channel when client unregister. group:{}, clientChannelInfo:{}, removed:{}",
                        group, info, removed);
                }
            }
        }

        @Override
        public void shutdown() {

        }
    }

    protected class ProducerChangeListenerImpl implements ProducerChangeListener {

        @Override
        public void handle(ProducerGroupEvent event, String group, ClientChannelInfo clientChannelInfo) {
            if (event == ProducerGroupEvent.CLIENT_UNREGISTER) {
                removeSession(clientChannelInfo);
            }
        }
    }
}
