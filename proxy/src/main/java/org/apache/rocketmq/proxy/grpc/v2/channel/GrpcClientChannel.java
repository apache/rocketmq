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
package org.apache.rocketmq.proxy.grpc.v2.channel;

import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.NotifyUnsubscribeLiteCommand;
import apache.rocketmq.v2.PrintThreadStackTraceCommand;
import apache.rocketmq.v2.RecoverOrphanedTransactionCommand;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.TelemetryCommand;
import apache.rocketmq.v2.VerifyMessageCommand;
import com.google.common.base.MoreObjects;
import com.google.common.collect.ComparisonChain;
import com.google.common.hash.Hashing;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.TextFormat;
import com.google.protobuf.util.JsonFormat;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.netty.channel.Channel;
import io.netty.channel.ChannelId;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.rocketmq.broker.transaction.TransactionCheckChannel;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.proxy.common.ContextVariable;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.common.channel.ChannelHelper;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcClientSettingsManager;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcConverter;
import org.apache.rocketmq.proxy.processor.channel.ChannelExtendAttributeGetter;
import org.apache.rocketmq.proxy.processor.channel.ChannelProtocolType;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannelConverter;
import org.apache.rocketmq.proxy.service.relay.ProxyChannel;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayResult;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayService;
import org.apache.rocketmq.proxy.service.transaction.TransactionData;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.ConsumeMessageDirectlyResult;
import org.apache.rocketmq.remoting.protocol.body.ConsumerRunningInfo;
import org.apache.rocketmq.remoting.protocol.header.CheckTransactionStateRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.ConsumeMessageDirectlyResultRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.GetConsumerRunningInfoRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.NotifyUnsubscribeLiteRequestHeader;

public class GrpcClientChannel extends ProxyChannel implements ChannelExtendAttributeGetter, RemoteChannelConverter, TransactionCheckChannel {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.PROXY_LOGGER_NAME);

    private final GrpcChannelManager grpcChannelManager;
    private final GrpcClientSettingsManager grpcClientSettingsManager;

    private static final class Binding {
        final StreamObserver<TelemetryCommand> observer;
        final String principal;
        final String remoteAddress;

        Binding(StreamObserver<TelemetryCommand> observer, String principal, String remoteAddress) {
            this.observer = observer;
            this.principal = principal;
            this.remoteAddress = remoteAddress;
        }
    }

    private final AtomicReference<Binding> telemetryCommandRef = new AtomicReference<>();
    private final String sessionKeyHash;
    private final String instanceId;
    private final String sessionId = UUID.randomUUID().toString();
    private volatile Object registration;
    private final Object telemetryWriteLock = new Object();
    private final String clientId;

    public GrpcClientChannel(ProxyRelayService proxyRelayService, GrpcClientSettingsManager grpcClientSettingsManager,
        GrpcChannelManager grpcChannelManager, ProxyContext ctx, String clientId) {
        this(proxyRelayService, grpcClientSettingsManager, grpcChannelManager, ctx, clientId, ctx.getSessionPrincipal() != null);
    }

    protected GrpcClientChannel(ProxyRelayService proxyRelayService, GrpcClientSettingsManager grpcClientSettingsManager,
        GrpcChannelManager grpcChannelManager, ProxyContext ctx, String clientId, boolean includeSessionHash) {
        super(proxyRelayService, null, new GrpcChannelId(Objects.toString(ctx.getSessionKey(), clientId)),
            ctx.getRemoteAddress(),
            ctx.getLocalAddress());
        this.grpcChannelManager = grpcChannelManager;
        this.grpcClientSettingsManager = grpcClientSettingsManager;
        this.clientId = clientId;
        this.instanceId = ctx.getVal(ContextVariable.NAMESPACE_V2);
        this.sessionKeyHash = includeSessionHash ? sessionKeyHash(getSessionKey()) : null;
    }

    @Override
    public String getChannelExtendAttribute() {
        Settings settings = this.grpcClientSettingsManager.getRawClientSettings(getSessionKey());
        if (settings == null) {
            return null;
        }
        try {
            return JsonFormat.printer().print(settings);
        } catch (InvalidProtocolBufferException e) {
            log.error("convert settings to json data failed. settings:{}", settings, e);
        }
        return null;
    }

    public static Settings parseChannelExtendAttribute(Channel channel) {
        if (ChannelHelper.getChannelProtocolType(channel).equals(ChannelProtocolType.GRPC_V2) &&
            channel instanceof ChannelExtendAttributeGetter) {
            String attr = ((ChannelExtendAttributeGetter) channel).getChannelExtendAttribute();
            if (attr == null) {
                return null;
            }

            Settings.Builder builder = Settings.newBuilder();
            try {
                JsonFormat.parser().merge(attr, builder);
                return builder.build();
            } catch (InvalidProtocolBufferException e) {
                log.error("convert settings json data to settings failed. data:{}", attr, e);
                return null;
            }
        }
        return null;
    }

    @Override
    public RemoteChannel toRemoteChannel() {
        return new RemoteChannel(
            ConfigurationManager.getProxyConfig().getLocalServeAddr(),
            this.getRemoteAddress(),
            this.getLocalAddress(),
            ChannelProtocolType.GRPC_V2,
            this.getChannelExtendAttribute(),
            sessionId,
            getInstanceId(),
            sessionKeyHash);
    }

    protected static class GrpcChannelId implements ChannelId {

        private final String clientId;

        public GrpcChannelId(String clientId) {
            this.clientId = clientId;
        }

        @Override
        public String asShortText() {
            return this.clientId;
        }

        @Override
        public String asLongText() {
            return this.clientId;
        }

        @Override
        public int compareTo(ChannelId o) {
            if (this == o) {
                return 0;
            }
            if (o instanceof GrpcChannelId) {
                GrpcChannelId other = (GrpcChannelId) o;
                return ComparisonChain.start()
                    .compare(this.clientId, other.clientId)
                    .result();
            }

            return asLongText().compareTo(o.asLongText());
        }
    }

    public String getSessionId() {
        return sessionId;
    }

    public String getSessionKey() {
        return id().asLongText();
    }

    public static String sessionKeyHash(String key) {
        return Hashing.sha256().hashString(key, StandardCharsets.UTF_8).toString();
    }

    public String getSessionKeyHash() {
        return sessionKeyHash;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public Object getRegistration() {
        return registration;
    }

    public static final class LocalConsumerRegistration {
        public final String group;
        public final ClientType type;
        public final String connection;
        public volatile boolean registered;
        public volatile boolean heartbeat;
        private volatile String pendingConnection;
        private volatile long pendingUntil;

        public LocalConsumerRegistration(String group, ClientType type, String connection) {
            this.group = group;
            this.type = type;
            this.connection = connection;
        }

        public void rememberReconnect(String connection) {
            pendingUntil = System.currentTimeMillis() + ConfigurationManager.getProxyConfig().getChannelExpiredTimeout();
            pendingConnection = connection;
        }

        public boolean hasPendingHeartbeat(String connection) {
            return connection.equals(pendingConnection) && System.currentTimeMillis() < pendingUntil;
        }
    }

    public void registerLocalConsumer(LocalConsumerRegistration registration) {
        this.registration = registration;
    }

    @Override
    public Channel transactionCheckTransport() {
        return this;
    }

    @Override
    public Object transactionCheckLock() {
        return telemetryWriteLock;
    }

    @Override
    public Object transactionCheckBinding() {
        return telemetryCommandRef.get();
    }

    @Override
    public String transactionCheckPrincipal() {
        Binding binding = telemetryCommandRef.get();
        return binding == null ? null : binding.principal;
    }

    @Override
    public String transactionCheckRemoteAddress() {
        Binding binding = telemetryCommandRef.get();
        return binding == null ? null : binding.remoteAddress;
    }

    public void setClientObserver(StreamObserver<TelemetryCommand> observer) {
        setClientObserver(observer, null, null, new Object());
    }

    public void setClientObserver(StreamObserver<TelemetryCommand> observer, String principal, ProxyContext context,
        Object registration) {
        synchronized (telemetryWriteLock) {
            Binding current = telemetryCommandRef.get();
            this.registration = registration;
            if (current == null || current.observer != observer || !Objects.equals(current.principal, principal)) {
                telemetryCommandRef.set(new Binding(observer, principal,
                    context == null ? getRemoteAddress() : context.getRemoteAddress()));
            }
        }
    }

    void unbind() {
        synchronized (telemetryWriteLock) {
            telemetryCommandRef.set(null);
        }
    }

    protected void clearClientObserver(StreamObserver<TelemetryCommand> observer) {
        tryClearClientObserver(observer);
    }

    public boolean tryClearClientObserver(StreamObserver<TelemetryCommand> observer) {
        synchronized (telemetryWriteLock) {
            Binding current = telemetryCommandRef.get();
            return current != null && current.observer == observer && telemetryCommandRef.compareAndSet(current, null);
        }
    }

    @Override
    public boolean isOpen() {
        return this.telemetryCommandRef.get() != null;
    }

    @Override
    public boolean isActive() {
        return this.telemetryCommandRef.get() != null;
    }

    @Override
    public boolean isWritable() {
        return this.telemetryCommandRef.get() != null;
    }

    @Override
    protected CompletableFuture<Void> processOtherMessage(Object msg) {
        if (msg instanceof TelemetryCommand) {
            TelemetryCommand response = (TelemetryCommand) msg;
            this.writeTelemetryCommand(response);
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected CompletableFuture<Void> processCheckTransaction(CheckTransactionStateRequestHeader header,
        MessageExt messageExt, TransactionData transactionData, CompletableFuture<ProxyRelayResult<Void>> responseFuture) {
        CompletableFuture<Void> writeFuture = new CompletableFuture<>();
        try {
            this.writeTelemetryCommand(TelemetryCommand.newBuilder()
                .setRecoverOrphanedTransactionCommand(RecoverOrphanedTransactionCommand.newBuilder()
                    .setTransactionId(transactionData.getTransactionId())
                    .setMessage(GrpcConverter.getInstance().buildMessage(messageExt))
                    .build())
                .build());
            responseFuture.complete(null);
            writeFuture.complete(null);
        } catch (Throwable t) {
            responseFuture.completeExceptionally(t);
            writeFuture.completeExceptionally(t);
        }
        return writeFuture;
    }

    @Override
    protected CompletableFuture<Void> processNotifyUnsubscribeLite(NotifyUnsubscribeLiteRequestHeader header) {
        final String group = header.getConsumerGroup();
        final String liteTopic = header.getLiteTopic();
        NotifyUnsubscribeLiteCommand unsubscribeLiteCommand = NotifyUnsubscribeLiteCommand.newBuilder()
            .setLiteTopic(liteTopic)
            .build();

        TelemetryCommand telemetryCommand = TelemetryCommand.newBuilder()
            .setNotifyUnsubscribeLiteCommand(unsubscribeLiteCommand)
            .build();

        this.writeTelemetryCommand(telemetryCommand);

        log.info("notifyUnsubscribeLite liteTopic:{} group:{} clientId:{}", liteTopic, group, clientId);

        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected CompletableFuture<Void> processGetConsumerRunningInfo(RemotingCommand command,
        GetConsumerRunningInfoRequestHeader header,
        CompletableFuture<ProxyRelayResult<ConsumerRunningInfo>> responseFuture) {
        if (Objects.isNull(header) || !header.isJstackEnable()) {
            // The gRPC v2 telemetry protocol only offers PrintThreadStackTraceCommand for this
            // request: there is no command that reports consumer running info without a stack dump.
            // Returning without touching responseFuture used to leave the caller hanging until
            // GrpcChannelManager#scanExpireResultFuture fired SYSTEM_BUSY "call remote timeout",
            // which both wastes grpcProxyRelayRequestTimeoutInSeconds and misreports the cause as a
            // timeout. REQUEST_CODE_NOT_SUPPORTED is the accurate code here: the request itself is
            // understood and the peer is healthy, the protocol simply cannot serve this variant.
            // (SYSTEM_ERROR/SYSTEM_BUSY would advertise a retryable proxy-side fault, which is
            // wrong and would make callers loop.)
            if (responseFuture != null) {
                responseFuture.complete(new ProxyRelayResult<>(ResponseCode.REQUEST_CODE_NOT_SUPPORTED,
                    "gRPC v2 protocol cannot report consumer running info without jstack, "
                        + "retry with jstackEnable=true",
                    null));
            }
            return CompletableFuture.completedFuture(null);
        }
        this.writeTelemetryCommand(TelemetryCommand.newBuilder()
            .setPrintThreadStackTraceCommand(PrintThreadStackTraceCommand.newBuilder()
                .setNonce(this.grpcChannelManager.addResponseFuture(responseFuture))
                .build())
            .build());
        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected CompletableFuture<Void> processConsumeMessageDirectly(RemotingCommand command,
        ConsumeMessageDirectlyResultRequestHeader header,
        MessageExt messageExt, CompletableFuture<ProxyRelayResult<ConsumeMessageDirectlyResult>> responseFuture) {
        this.writeTelemetryCommand(TelemetryCommand.newBuilder()
            .setVerifyMessageCommand(VerifyMessageCommand.newBuilder()
                .setNonce(this.grpcChannelManager.addResponseFuture(responseFuture))
                .setMessage(GrpcConverter.getInstance().buildMessage(messageExt))
                .build())
            .build());
        return CompletableFuture.completedFuture(null);
    }

    public String getClientId() {
        return clientId;
    }

    public void writeTelemetryCommand(TelemetryCommand command) {
        synchronized (this.telemetryWriteLock) {
            Binding binding = telemetryCommandRef.get();
            if (binding == null) {
                log.warn("telemetry command observer is null when try to write data. command:{}, channel:{}", TextFormat.shortDebugString(command), this);
                return;
            }
            try {
                binding.observer.onNext(command);
            } catch (StatusRuntimeException | IllegalStateException exception) {
                log.warn("write telemetry failed. command:{}", command, exception);
                this.clearClientObserver(binding.observer);
            }
        }
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this)
            .add("clientId", clientId)
            .add("remoteAddress", getRemoteAddress())
            .add("localAddress", getLocalAddress())
            .toString();
    }
}
