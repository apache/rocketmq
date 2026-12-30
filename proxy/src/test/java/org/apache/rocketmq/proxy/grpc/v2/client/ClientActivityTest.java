/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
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
import apache.rocketmq.v2.FilterType;
import apache.rocketmq.v2.HeartbeatRequest;
import apache.rocketmq.v2.HeartbeatResponse;
import apache.rocketmq.v2.LiteSubscriptionAction;
import apache.rocketmq.v2.NotifyClientTerminationRequest;
import apache.rocketmq.v2.NotifyClientTerminationResponse;
import apache.rocketmq.v2.Publishing;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SubscriptionEntry;
import apache.rocketmq.v2.SyncLiteSubscriptionRequest;
import apache.rocketmq.v2.SyncLiteSubscriptionResponse;
import apache.rocketmq.v2.TelemetryCommand;
import apache.rocketmq.v2.ThreadStackTrace;
import apache.rocketmq.v2.VerifyMessageResult;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupEvent;
import org.apache.rocketmq.broker.client.ProducerGroupEvent;
import org.apache.rocketmq.broker.client.ProducerManager;
import org.apache.rocketmq.common.attribute.TopicMessageType;
import org.apache.rocketmq.common.lite.LiteSubscriptionDTO;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.grpc.v2.BaseActivityTest;
import org.apache.rocketmq.proxy.grpc.v2.ContextStreamObserver;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcChannelManager;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcClientSettingsManager;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcValidator;
import org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayResult;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.CMResult;
import org.apache.rocketmq.remoting.protocol.body.ConsumeMessageDirectlyResult;
import org.apache.rocketmq.remoting.protocol.body.ConsumerRunningInfo;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;
import org.assertj.core.util.Lists;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.MockitoJUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ClientActivityTest extends BaseActivityTest {

    private static final String TOPIC = "topic";
    private static final String CONSUMER_GROUP = "consumerGroup";

    private ClientActivity clientActivity;
    @Mock
    private GrpcChannelManager grpcChannelManagerMock;
    @Mock
    private CompletableFuture<ProxyRelayResult<ConsumerRunningInfo>> runningInfoFutureMock;
    @Captor
    ArgumentCaptor<ProxyRelayResult<ConsumerRunningInfo>> runningInfoArgumentCaptor;
    @Mock
    private CompletableFuture<ProxyRelayResult<ConsumeMessageDirectlyResult>> resultFutureMock;
    @Captor
    ArgumentCaptor<ProxyRelayResult<ConsumeMessageDirectlyResult>> resultArgumentCaptor;

    @Before
    public void before() throws Throwable {
        super.before();
        doCallRealMethod().when(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());
        doCallRealMethod().when(messagingProcessor).prepareConsumerRegistration(any(), anyString(), any(), any(),
            any(), any(), anyBoolean());
        this.clientActivity = new ClientActivity(this.messagingProcessor, this.grpcClientSettingsManager, grpcChannelManager);
    }

    protected TelemetryCommand sendProducerTelemetry(ProxyContext context) throws Throwable {
        return this.sendClientTelemetry(
            context,
            Settings.newBuilder()
                .setClientType(ClientType.PRODUCER)
                .setPublishing(Publishing.newBuilder()
                    .addTopics(Resource.newBuilder().setName(TOPIC).build())
                    .build())
                .build()).get();
    }

    protected HeartbeatResponse sendProducerHeartbeat(ProxyContext context) throws Throwable {
        return this.clientActivity.heartbeat(context, HeartbeatRequest.newBuilder()
            .setClientType(ClientType.PRODUCER)
            .build()).get();
    }

    @Test
    public void testCancelTelemetryBeforeFirstCommand() {
        ContextStreamObserver<TelemetryCommand> observer = clientActivity.telemetry(mock(StreamObserver.class));
        observer.onError(Status.CANCELLED.asRuntimeException());
        ProxyContext ctx = createContext();
        observer.onNext(ctx, liteSettings());
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey())).isNull();
        verify(grpcClientSettingsManager, times(0)).offlineClientLiteSubscription(any(), any(), any());
    }

    private TelemetryCommand liteSettings() {
        return TelemetryCommand.newBuilder().setSettings(Settings.newBuilder()
            .setClientType(ClientType.LITE_PUSH_CONSUMER)
            .setSubscription(Subscription.newBuilder()
                .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP))
                .addSubscriptions(SubscriptionEntry.newBuilder()
                    .setTopic(Resource.newBuilder().setName(TOPIC))
                    .setExpression(FilterExpression.newBuilder().setType(FilterType.TAG).setExpression("*"))))).build();
    }

    @Test
    public void metadataFailuresDoNotPublishPartialRegistration() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        GrpcChannelManager channels = new GrpcChannelManager(proxyRelayService, settings);
        try {
            ClientActivity activity = new ClientActivity(messagingProcessor, settings, channels);
            ProxyContext ctx = createContext();
            TelemetryCommand producer = TelemetryCommand.newBuilder().setSettings(Settings.newBuilder()
                .setClientType(ClientType.PRODUCER).setPublishing(Publishing.newBuilder()
                    .addTopics(Resource.newBuilder().setName(TOPIC))
                    .addTopics(Resource.newBuilder().setName("second")))).build();
            when(metadataService.getTopicMessageType(ctx, "second")).thenThrow(new IllegalStateException("metadata"));
            StreamObserver<TelemetryCommand> failed = mock(StreamObserver.class);
            activity.telemetry(failed).onNext(ctx, producer);
            verify(failed).onError(any());
            verify(messagingProcessor, times(0)).registerProducer(any(), any(), any());
            assertThat(channels.getClientChannels()).isEmpty();
            assertThat(settings.getRawClientSettings(ctx.getSessionKey())).isNull();

            activity.telemetry(mock(StreamObserver.class)).onNext(ctx, liteSettings());
            GrpcClientChannel current = channels.getChannel(ctx.getSessionKey());
            Object binding = current.transactionCheckBinding();
            Settings previous = settings.getRawClientSettings(ctx.getSessionKey());
            when(messagingProcessor.getSubscriptionGroupConfig(ctx, CONSUMER_GROUP)).thenThrow(new IllegalStateException("metadata"));
            activity.telemetry(failed).onNext(ctx, liteSettings());
            verify(failed, times(2)).onError(any());
            verify(messagingProcessor).registerConsumer(any(), anyString(), any(), any(), any(), any(), any(), anyBoolean());
            assertThat(current.transactionCheckBinding()).isSameAs(binding);
            assertThat(settings.getRawClientSettings(ctx.getSessionKey())).isSameAs(previous);
        } finally {
            channels.shutdown();
        }
    }

    @Test
    public void removedProducerTopicExpiresWithoutClosingActiveTopic() throws Exception {
        ProducerManager manager = new ProducerManager();
        manager.appendProducerChangeListener(clientActivity.new ProducerChangeListenerImpl());
        doAnswer(call -> {
            manager.registerProducer(call.getArgument(1), call.getArgument(2));
            return null;
        }).when(messagingProcessor).registerProducer(any(), anyString(), any());
        ProxyContext ctx = createContext();
        Settings first = Settings.newBuilder().setClientType(ClientType.PRODUCER)
            .setPublishing(Publishing.newBuilder().addTopics(Resource.newBuilder().setName(TOPIC))).build();
        Settings both = first.toBuilder().setPublishing(first.getPublishing().toBuilder()
            .addTopics(Resource.newBuilder().setName("second"))).build();
        when(grpcClientSettingsManager.prepareClientSettings(any(), any())).thenAnswer(call -> call.getArgument(1));
        when(grpcClientSettingsManager.getClientSettings(any(), any())).thenAnswer(call -> call.getArgument(1));
        ContextStreamObserver<TelemetryCommand> stream = clientActivity.telemetry(mock(StreamObserver.class));
        stream.onNext(ctx, TelemetryCommand.newBuilder().setSettings(both).build());
        GrpcClientChannel channel = grpcChannelManager.getChannel(ctx.getSessionKey());
        ClientChannelInfo removed = manager.getGroupChannelTable().get("second").get(channel);
        ClientChannelInfo retained = manager.getGroupChannelTable().get(TOPIC).get(channel);
        assertThat(removed).isNotSameAs(retained);
        assertThat(removed.getRegistration()).isSameAs(retained.getRegistration());
        removed.setLastUpdateTimestamp(0);
        stream.onNext(ctx, TelemetryCommand.newBuilder().setSettings(first).build());
        when(grpcClientSettingsManager.getStoredClientSettings(ctx.getSessionKey())).thenReturn(first);
        assertEquals(Code.OK, clientActivity.heartbeat(ctx, HeartbeatRequest.getDefaultInstance()).get().getStatus().getCode());
        assertThat(removed.getLastUpdateTimestamp()).isZero();
        manager.scanNotActiveChannel();
        assertThat(manager.groupOnline("second")).isFalse();
        assertThat(manager.groupOnline(TOPIC)).isTrue();
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey())).isSameAs(channel);
        assertThat(channel.isOpen()).isTrue();
    }

    private Settings transactionSettings(ProxyContext ctx) {
        Settings settings = Settings.newBuilder().setClientType(ClientType.PRODUCER)
            .setPublishing(Publishing.newBuilder().addTopics(Resource.newBuilder().setName(TOPIC))).build();
        when(metadataService.getTopicMessageType(ctx, TOPIC)).thenReturn(TopicMessageType.TRANSACTION);
        when(grpcClientSettingsManager.prepareClientSettings(ctx, settings)).thenReturn(settings);
        when(grpcClientSettingsManager.getClientSettings(ctx, settings)).thenReturn(settings);
        when(grpcClientSettingsManager.getStoredClientSettings(ctx.getSessionKey())).thenReturn(settings);
        return settings;
    }

    @Test
    public void transactionSubscriptionFollowsRegistrationOutsideSessionLock() throws Throwable {
        ProxyContext ctx = createContext();
        doAnswer(call -> {
            assertThat(Thread.holdsLock(GrpcChannelManager.sessionLock(ctx.getSessionKey()))).isFalse();
            return null;
        }).when(messagingProcessor).addTransactionSubscription(ctx, TOPIC, TOPIC);
        Settings settings = transactionSettings(ctx);
        StreamObserver<TelemetryCommand> response = mock(StreamObserver.class);
        clientActivity.telemetry(response).onNext(ctx, TelemetryCommand.newBuilder().setSettings(settings).build());
        sendProducerHeartbeat(ctx);
        InOrder order = inOrder(messagingProcessor, response);
        order.verify(messagingProcessor).registerProducer(any(), anyString(), any());
        order.verify(messagingProcessor).addTransactionSubscription(ctx, TOPIC, TOPIC);
        order.verify(response).onNext(any());
        order.verify(messagingProcessor).registerProducer(any(), anyString(), any());
        order.verify(messagingProcessor).addTransactionSubscription(ctx, TOPIC, TOPIC);
    }

    @Test
    public void transactionSettingsDoNotReplyOnReplacementStream() {
        ProxyContext ctx = createContext();
        Settings settings = transactionSettings(ctx);
        StreamObserver<TelemetryCommand> first = mock(StreamObserver.class);
        StreamObserver<TelemetryCommand> replacement = mock(StreamObserver.class);
        doAnswer(call -> {
            grpcChannelManager.getChannel(ctx.getSessionKey()).setClientObserver(replacement);
            return null;
        }).when(messagingProcessor).addTransactionSubscription(ctx, TOPIC, TOPIC);
        clientActivity.telemetry(first).onNext(ctx, TelemetryCommand.newBuilder().setSettings(settings).build());
        verify(messagingProcessor).addTransactionSubscription(ctx, TOPIC, TOPIC);
        verify(first, times(0)).onNext(any());
        verify(replacement, times(0)).onNext(any());
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey()).isOpen()).isTrue();
    }

    @Test
    public void failedSecondTopicRollsBackFirstRegistrationAndNewChannel() {
        ProxyContext ctx = createContext();
        Settings settings = Settings.newBuilder().setClientType(ClientType.PRODUCER)
            .setPublishing(Publishing.newBuilder().addTopics(Resource.newBuilder().setName(TOPIC))
                .addTopics(Resource.newBuilder().setName("second"))).build();
        when(metadataService.getTopicMessageType(ctx, TOPIC)).thenReturn(TopicMessageType.TRANSACTION);
        doNothing().doThrow(new IllegalArgumentException("second")).when(messagingProcessor)
            .registerProducer(any(), anyString(), any());
        when(grpcClientSettingsManager.prepareClientSettings(ctx, settings)).thenReturn(settings);
        when(grpcClientSettingsManager.getClientSettings(ctx, settings)).thenReturn(settings);
        StreamObserver<TelemetryCommand> response = mock(StreamObserver.class);
        clientActivity.telemetry(response).onNext(ctx, TelemetryCommand.newBuilder().setSettings(settings).build());
        verify(response).onError(any());
        verify(messagingProcessor).unRegisterProducer(any(), anyString(), any());
        verify(messagingProcessor, times(0)).addTransactionSubscription(any(), anyString(), anyString());
        verify(grpcClientSettingsManager, times(0)).storeClientSettings(anyString(), any());
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey())).isNull();
    }

    @Test
    public void cancelDuringMetadataLookupPreventsRegistration() throws Exception {
        ProxyContext ctx = createContext();
        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        ContextStreamObserver<TelemetryCommand> stream = clientActivity.telemetry(mock(StreamObserver.class));
        when(metadataService.getTopicMessageType(ctx, TOPIC)).thenAnswer(invocation -> {
            started.complete(null);
            release.get(5, TimeUnit.SECONDS);
            return TopicMessageType.TRANSACTION;
        });
        Settings producer = Settings.newBuilder().setClientType(ClientType.PRODUCER)
            .setPublishing(Publishing.newBuilder().addTopics(Resource.newBuilder().setName(TOPIC))).build();
        when(grpcClientSettingsManager.prepareClientSettings(ctx, producer)).thenReturn(producer);
        when(grpcClientSettingsManager.getClientSettings(ctx, producer)).thenReturn(producer);
        CompletableFuture<Void> worker = CompletableFuture.runAsync(() ->
            stream.onNext(ctx, TelemetryCommand.newBuilder().setSettings(producer).build()));
        try {
            started.get(3, TimeUnit.SECONDS);
            CompletableFuture.runAsync(() -> stream.onError(Status.CANCELLED.asRuntimeException())).get(2, TimeUnit.SECONDS);
            CompletableFuture.runAsync(() -> {
                synchronized (GrpcChannelManager.sessionLock(ctx.getSessionKey())) {
                    assertThat(stream.isClosed()).isTrue();
                }
            }).get(2, TimeUnit.SECONDS);
        } finally {
            release.complete(null);
        }
        worker.get(3, TimeUnit.SECONDS);
        verify(messagingProcessor, times(0)).addTransactionSubscription(any(), anyString(), anyString());
        verify(messagingProcessor, times(0)).registerProducer(any(), anyString(), any());
        verify(grpcClientSettingsManager, times(0)).storeClientSettings(anyString(), any());
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey())).isNull();
    }

    @Test
    public void missingClientIdFailsAsynchronously() {
        ProxyContext ctx = ProxyContext.create();
        assertThat(clientActivity.heartbeat(ctx, HeartbeatRequest.getDefaultInstance()).isCompletedExceptionally()).isTrue();
        assertThat(clientActivity.notifyClientTermination(ctx, NotifyClientTerminationRequest.getDefaultInstance())
            .isCompletedExceptionally()).isTrue();
    }

    @Test
    public void failedReconnectKeepsRegisteredStream() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        GrpcChannelManager channels = new GrpcChannelManager(proxyRelayService, settings);
        try {
            ClientActivity activity = new ClientActivity(messagingProcessor, settings, channels);
            ProxyContext ctx = createContext();
            ctx.bindGrpcSession("a");
            StreamObserver<TelemetryCommand> original = mock(StreamObserver.class);
            activity.telemetry(original).onNext(ctx, liteSettings());
            GrpcClientChannel channel = channels.getChannel(ctx.getSessionKey());
            ArgumentCaptor<ClientChannelInfo> info = ArgumentCaptor.forClass(ClientChannelInfo.class);
            verify(messagingProcessor).registerConsumer(any(), anyString(), info.capture(), any(), any(), any(), any(), anyBoolean());
            Object registration = info.getValue().getRegistration();
            assertThat(registration).isNotNull().isSameAs(channel.getRegistration());
            Settings previous = settings.getRawClientSettings(ctx.getSessionKey());
            doThrow(new IllegalArgumentException("invalid subscription")).when(messagingProcessor)
                .registerConsumer(any(), anyString(), any(), any(), any(), any(), any(), anyBoolean());
            StreamObserver<TelemetryCommand> failed = mock(StreamObserver.class);
            activity.telemetry(failed).onNext(ctx, liteSettings());
            verify(failed).onError(any());
            assertThat(channel.getRegistration()).isSameAs(registration);
            assertThat(settings.getRawClientSettings(ctx.getSessionKey())).isSameAs(previous);
            channel.writeTelemetryCommand(liteSettings());
            verify(original, times(2)).onNext(any());
        } finally {
            channels.shutdown();
        }
    }

    @Test
    public void partialReconnectRestoresProducerAndReverseIndex() throws Throwable {
        ProducerManager manager = new ProducerManager();
        doAnswer(call -> {
            String topic = call.getArgument(1);
            if ("failed".equals(topic)) {
                throw new IllegalArgumentException(topic);
            }
            manager.registerProducer(topic, call.getArgument(2));
            return null;
        }).when(messagingProcessor).registerProducer(any(), anyString(), any());
        doAnswer(call -> {
            manager.unregisterProducer(call.getArgument(1), call.getArgument(2));
            return null;
        }).when(messagingProcessor).unRegisterProducer(any(), anyString(), any());
        ProxyContext ctx = createContext();
        sendProducerTelemetry(ctx);
        GrpcClientChannel channel = grpcChannelManager.getChannel(ctx.getSessionKey());
        Object registration = channel.getRegistration();
        for (boolean sameTopic : new boolean[] {true, false}) {
            Settings.Builder next = grpcClientSettingsManager.getRawClientSettings(ctx.getSessionKey()).toBuilder();
            if (!sameTopic) {
                next.getPublishingBuilder().clearTopics();
            }
            next.getPublishingBuilder().addTopics(Resource.newBuilder().setName("added"))
                .addTopics(Resource.newBuilder().setName("failed"));
            StreamObserver<TelemetryCommand> failed = mock(StreamObserver.class);
            clientActivity.telemetry(failed).onNext(ctx, TelemetryCommand.newBuilder().setSettings(next).build());
            verify(failed).onError(any());
            assertThat(manager.getGroupChannelTable().get(TOPIC).get(channel).getRegistration()).isSameAs(registration);
            assertThat(manager.getGroupChannelTable().get("added")).isNullOrEmpty();
            assertThat(manager.findChannel(ctx.getClientID())).isSameAs(channel);
        }
    }

    @Test
    public void failedProducerReconnectKeepsTransactionBinding() throws Throwable {
        ProxyContext ctx = createContext();
        sendProducerTelemetry(ctx);
        GrpcClientChannel channel = grpcChannelManager.getChannel(ctx.getSessionKey());
        Object binding = channel.transactionCheckBinding();
        Object registration = channel.getRegistration();
        doThrow(new IllegalArgumentException("invalid producer")).when(messagingProcessor)
            .registerProducer(any(), anyString(), any());
        StreamObserver<TelemetryCommand> failed = mock(StreamObserver.class);
        clientActivity.telemetry(failed).onNext(ctx, TelemetryCommand.newBuilder()
            .setSettings(grpcClientSettingsManager.getRawClientSettings(ctx.getSessionKey())).build());
        verify(failed).onError(any());
        assertThat(channel.transactionCheckBinding()).isNotNull().isSameAs(binding);
        assertThat(channel.getRegistration()).isNotNull().isSameAs(registration);
    }

    @Test
    public void missingPubSubClosesStreamBeforeQueuedSettings() {
        StreamObserver<TelemetryCommand> response = mock(StreamObserver.class);
        ContextStreamObserver<TelemetryCommand> stream = clientActivity.telemetry(response);
        ProxyContext ctx = createContext();
        stream.onNext(ctx, TelemetryCommand.newBuilder().setSettings(Settings.getDefaultInstance()).build());
        stream.onNext(ctx, liteSettings());
        stream.onCompleted();
        verify(response).onError(any());
        verify(response, times(0)).onCompleted();
        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey())).isNull();
    }

    @Test
    public void cancellationRechecksBindingAfterPreparingLiteRemoval() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        ClientActivity activity = new ClientActivity(messagingProcessor, settings, grpcChannelManager);
        ProxyContext ctx = createContext();
        String key = ctx.getSessionKey();
        ContextStreamObserver<TelemetryCommand> old = activity.telemetry(mock(StreamObserver.class));
        old.onNext(ctx, liteSettings());
        GrpcClientChannel channel = grpcChannelManager.getChannel(key);
        Object first = channel.getRegistration();
        doAnswer(call -> {
            assertThat(Thread.holdsLock(GrpcChannelManager.sessionLock(key))).isFalse();
            activity.telemetry(mock(StreamObserver.class)).onNext(ctx, liteSettings());
            return call.callRealMethod();
        }).when(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());

        old.onError(Status.UNAVAILABLE.asRuntimeException());

        assertThat(channel.getRegistration()).isNotSameAs(first);
        assertThat(channel.isOpen()).isTrue();
        verify(messagingProcessor, times(0)).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void terminationClaimsSettingsBeforeReadingMappedValues() throws Throwable {
        ProxyContext ctx = createContext();
        NotifyClientTerminationRequest request = NotifyClientTerminationRequest.newBuilder()
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build();
        for (ClientType type : new ClientType[] {ClientType.PRODUCER, ClientType.PUSH_CONSUMER, ClientType.SIMPLE_CONSUMER}) {
            Settings.Builder settings = Settings.newBuilder().setClientType(type);
            if (type == ClientType.PRODUCER) {
                settings.setPublishing(Publishing.newBuilder().addTopics(Resource.newBuilder().setName(TOPIC)));
            } else {
                settings.setSubscription(liteSettings().getSettings().getSubscription());
            }
            Settings stored = settings.build();
            sendClientTelemetry(ctx, stored).get();
            when(grpcClientSettingsManager.getRawClientSettings(ctx.getSessionKey())).thenAnswer(call -> {
                Code duplicate = clientActivity.notifyClientTermination(createContext(), request).join().getStatus().getCode();
                assertEquals(Code.UNRECOGNIZED_CLIENT_TYPE, duplicate);
                return stored;
            }).thenReturn(stored);
            assertEquals(Code.OK, clientActivity.notifyClientTermination(ctx, request).get().getStatus().getCode());
        }
        verify(messagingProcessor).unRegisterProducer(any(), any(), any());
        verify(messagingProcessor, times(2)).unRegisterConsumer(any(), any(), any());
        verify(messagingProcessor, times(0)).prepareLiteSubscriptionRemoval(any(), any(), anyLong());
    }

    @Test
    public void localTerminationRechecksChannelAfterConnectionMatch() throws Exception {
        ProxyContext ctx = createContext();
        NotifyClientTerminationRequest request = NotifyClientTerminationRequest.newBuilder()
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build();
        grpcChannelManager.createChannel(ctx, ctx.getClientID()).registerLocalConsumer(
            new GrpcClientChannel.LocalConsumerRegistration(CONSUMER_GROUP, ClientType.PUSH_CONSUMER, ctx.getRemoteAddress()));
        ClientActivity delayed = new ClientActivity(messagingProcessor, grpcClientSettingsManager, grpcChannelManager) {
            @Override
            protected String consumerConnection(ProxyContext context) {
                assertEquals(Code.OK, clientActivity.notifyClientTermination(createContext(), request).join().getStatus().getCode());
                return super.consumerConnection(context);
            }
        };
        assertEquals(Code.UNRECOGNIZED_CLIENT_TYPE, delayed.notifyClientTermination(ctx, request).get().getStatus().getCode());
        verify(messagingProcessor).unRegisterConsumer(any(), any(), any());
    }

    @Test
    public void liteTerminationRejectsDuplicateDuringPreparation() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        ClientActivity activity = new ClientActivity(messagingProcessor, settings, grpcChannelManager);
        ProxyContext ctx = createContext();
        activity.telemetry(mock(StreamObserver.class)).onNext(ctx, liteSettings());
        NotifyClientTerminationRequest request = NotifyClientTerminationRequest.newBuilder()
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build();
        doAnswer(call -> {
            CompletableFuture<Code> duplicate = CompletableFuture.supplyAsync(() ->
                activity.notifyClientTermination(createContext(), request).join().getStatus().getCode());
            assertThat(duplicate).succeedsWithin(3, TimeUnit.SECONDS).isEqualTo(Code.UNRECOGNIZED_CLIENT_TYPE);
            verify(messagingProcessor, times(0)).unRegisterConsumer(any(), any(), any());
            return call.callRealMethod();
        }).doThrow(new java.util.concurrent.TimeoutException("duplicate lookup"))
            .when(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());

        assertEquals(Code.OK, activity.notifyClientTermination(ctx, request).get().getStatus().getCode());
        verify(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());
        verify(messagingProcessor).unRegisterConsumer(any(), any(), any());
        verify(messagingProcessor).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void liteTerminationRechecksBindingAfterPreparingRemoval() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        ClientActivity activity = new ClientActivity(messagingProcessor, settings, grpcChannelManager);
        ProxyContext ctx = createContext();
        String key = ctx.getSessionKey();
        activity.telemetry(mock(StreamObserver.class)).onNext(ctx, liteSettings());
        GrpcClientChannel channel = grpcChannelManager.getChannel(key);
        Settings stored = settings.getStoredClientSettings(key);
        Object replacement = new Object();
        doAnswer(call -> {
            assertThat(Thread.holdsLock(GrpcChannelManager.sessionLock(key))).isFalse();
            channel.setClientObserver(mock(StreamObserver.class), null, ctx, replacement);
            return call.callRealMethod();
        }).when(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());

        NotifyClientTerminationRequest request = NotifyClientTerminationRequest.newBuilder()
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build();
        assertEquals(Code.OK, activity.notifyClientTermination(ctx, request).get().getStatus().getCode());
        assertThat(grpcChannelManager.getChannel(key)).isSameAs(channel);
        assertThat(channel.getRegistration()).isSameAs(replacement);
        assertThat(settings.getStoredClientSettings(key)).isSameAs(stored);
        verify(messagingProcessor, times(0)).unRegisterConsumer(any(), any(), any());
        verify(messagingProcessor, times(0)).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void cancellationHandlesLitePreparationFailure() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        ClientActivity activity = new ClientActivity(messagingProcessor, settings, grpcChannelManager);
        ProxyContext ctx = createContext();
        ContextStreamObserver<TelemetryCommand> stream = activity.telemetry(mock(StreamObserver.class));
        stream.onNext(ctx, liteSettings());
        doThrow(new java.util.concurrent.TimeoutException("route timeout")).when(messagingProcessor)
            .prepareLiteSubscriptionRemoval(any(), any(), anyLong());

        stream.onError(Status.CANCELLED.asRuntimeException());
        stream.onError(Status.CANCELLED.asRuntimeException());

        assertThat(grpcChannelManager.getChannel(ctx.getSessionKey()).isOpen()).isFalse();
        verify(messagingProcessor).prepareLiteSubscriptionRemoval(any(), any(), anyLong());
        verify(messagingProcessor, times(0)).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void lateEventsPreserveNewStreamAndOtherPrincipal() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        GrpcChannelManager channels = new GrpcChannelManager(proxyRelayService, settings);
        try {
            ClientActivity activity = new ClientActivity(messagingProcessor, settings, channels);
            ProxyContext a = createContext();
            ProxyContext b = createContext();
            a.bindGrpcSession("a");
            b.bindGrpcSession("b");
            ContextStreamObserver<TelemetryCommand> old = activity.telemetry(mock(StreamObserver.class));
            old.onNext(a, liteSettings());
            GrpcClientChannel channel = channels.getChannel(a.getSessionKey());
            ClientChannelInfo oldInfo = new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, 1, channel.getRegistration());
            ContextStreamObserver<TelemetryCommand> replacement = activity.telemetry(mock(StreamObserver.class));
            replacement.onNext(a, liteSettings());
            ContextStreamObserver<TelemetryCommand> other = activity.telemetry(mock(StreamObserver.class));
            other.onNext(b, liteSettings());
            old.onError(Status.CANCELLED.asRuntimeException());
            activity.new ConsumerIdsChangeListenerImpl().handle(ConsumerGroupEvent.CLIENT_UNREGISTER, CONSUMER_GROUP, oldInfo);
            activity.new ProducerChangeListenerImpl().handle(ProducerGroupEvent.CLIENT_UNREGISTER, TOPIC, oldInfo);
            assertThat(channels.getChannel(a.getSessionKey())).isSameAs(channel);
            assertThat(channel.transactionCheckPrincipal()).isEqualTo("a");
            assertThat(channels.getChannel(b.getSessionKey()).transactionCheckPrincipal()).isEqualTo("b");
            assertThat(settings.getClientSettings(a)).isNotNull();
            other.onCompleted();
            assertThat(channels.getChannel(b.getSessionKey()).isOpen()).isFalse();
            verify(messagingProcessor, times(0)).syncLiteSubscription(any(), any(), anyLong());
            when(messagingProcessor.syncLiteSubscription(any(), any(), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
            replacement.onError(Status.UNAVAILABLE.asRuntimeException());
            ArgumentCaptor<LiteSubscriptionDTO> dto = ArgumentCaptor.forClass(LiteSubscriptionDTO.class);
            verify(messagingProcessor).syncLiteSubscription(any(), dto.capture(), anyLong());
            assertEquals(CLIENT_ID, dto.getValue().getClientId());
            activity.notifyClientTermination(b, NotifyClientTerminationRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build()).get();
            verify(messagingProcessor, times(2)).syncLiteSubscription(any(), any(), anyLong());
            assertThat(channels.getChannel(b.getSessionKey())).isNull();
            assertThat(settings.getClientSettings(b)).isNull();
            assertThat(settings.getClientSettings(a)).isNotNull();
            ClientChannelInfo current = new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, 1, channel.getRegistration());
            activity.new ConsumerIdsChangeListenerImpl().handle(ConsumerGroupEvent.CLIENT_UNREGISTER, CONSUMER_GROUP, current);
            assertThat(channels.getChannel(a.getSessionKey())).isNull();
            assertThat(settings.getClientSettings(a)).isNull();
        } finally {
            channels.shutdown();
        }
    }

    @Test
    public void heartbeatDoesNotRegisterAnOrphanedSession() throws Exception {
        GrpcClientSettingsManager settings = new GrpcClientSettingsManager(messagingProcessor);
        ClientActivity activity = new ClientActivity(messagingProcessor, settings, grpcChannelManager);
        ProxyContext ctx = createContext();
        String key = ctx.getSessionKey();
        settings.storeClientSettings(key, liteSettings().getSettings());
        HeartbeatRequest request = HeartbeatRequest.newBuilder()
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP)).build();
        assertEquals(Code.UNRECOGNIZED_CLIENT_TYPE, activity.heartbeat(ctx, request).get().getStatus().getCode());
        assertThat(grpcChannelManager.getChannel(key)).isNull();

        GrpcClientChannel unbound = grpcChannelManager.createChannel(ctx, ctx.getClientID());
        assertEquals(Code.UNRECOGNIZED_CLIENT_TYPE, activity.heartbeat(ctx, request).get().getStatus().getCode());
        assertThat(unbound.getRegistration()).isNull();
        verify(messagingProcessor, times(0)).registerConsumer(any(), anyString(), any(), any(), any(), any(), any(), anyBoolean());
    }

    @Test
    public void testProducerHeartbeat() throws Throwable {
        ProxyContext context = createContext();

        this.sendProducerTelemetry(context);

        ArgumentCaptor<String> registerProducerGroupArgumentCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<ClientChannelInfo> channelInfoArgumentCaptor = ArgumentCaptor.forClass(ClientChannelInfo.class);
        doNothing().when(this.messagingProcessor).registerProducer(any(),
            registerProducerGroupArgumentCaptor.capture(),
            channelInfoArgumentCaptor.capture());

        ArgumentCaptor<String> txProducerGroupArgumentCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> txProducerTopicArgumentCaptor = ArgumentCaptor.forClass(String.class);
        doNothing().when(this.messagingProcessor).addTransactionSubscription(any(),
            txProducerGroupArgumentCaptor.capture(),
            txProducerTopicArgumentCaptor.capture()
        );

        when(this.metadataService.getTopicMessageType(any(), anyString())).thenReturn(TopicMessageType.TRANSACTION);

        HeartbeatResponse response = this.sendProducerHeartbeat(context);

        assertEquals(Code.OK, response.getStatus().getCode());

        assertEquals(Lists.newArrayList(TOPIC), registerProducerGroupArgumentCaptor.getAllValues());
        ClientChannelInfo clientChannelInfo = channelInfoArgumentCaptor.getValue();
        assertClientChannelInfo(clientChannelInfo, TOPIC);

        assertEquals(Lists.newArrayList(TOPIC), txProducerGroupArgumentCaptor.getAllValues());
        assertEquals(Lists.newArrayList(TOPIC), txProducerTopicArgumentCaptor.getAllValues());
    }

    protected TelemetryCommand sendConsumerTelemetry(ProxyContext context) throws Throwable {
        return this.sendClientTelemetry(
            context,
            Settings.newBuilder()
                .setClientType(ClientType.PUSH_CONSUMER)
                .setSubscription(Subscription.newBuilder()
                    .setGroup(Resource.newBuilder().setName("Group").build())
                    .addSubscriptions(SubscriptionEntry.newBuilder()
                        .setExpression(FilterExpression.newBuilder()
                            .setExpression("tag")
                            .setType(FilterType.TAG)
                            .build())
                        .setTopic(Resource.newBuilder().setName(TOPIC).build())
                        .build())
                    .build())
                .build()).get();
    }

    protected HeartbeatResponse sendConsumerHeartbeat(ProxyContext context) throws Throwable {
        return this.clientActivity.heartbeat(context, HeartbeatRequest.newBuilder()
            .setClientType(ClientType.PUSH_CONSUMER)
            .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP).build())
            .build()).get();
    }

    @Test
    public void testConsumerHeartbeat() throws Throwable {
        ProxyContext context = createContext();
        this.sendConsumerTelemetry(context);

        ArgumentCaptor<Set<SubscriptionData>> subscriptionDatasArgumentCaptor = ArgumentCaptor.forClass(Set.class);
        ArgumentCaptor<ClientChannelInfo> channelInfoArgumentCaptor = ArgumentCaptor.forClass(ClientChannelInfo.class);
        doNothing().when(this.messagingProcessor).registerConsumer(any(),
            anyString(),
            channelInfoArgumentCaptor.capture(),
            any(),
            any(),
            any(),
            subscriptionDatasArgumentCaptor.capture(),
            anyBoolean()
        );

        HeartbeatResponse response = this.sendConsumerHeartbeat(context);
        assertEquals(Code.OK, response.getStatus().getCode());

        ClientChannelInfo clientChannelInfo = channelInfoArgumentCaptor.getValue();
        assertClientChannelInfo(clientChannelInfo, CONSUMER_GROUP);

        SubscriptionData data = subscriptionDatasArgumentCaptor.getValue().stream().findAny().get();
        assertEquals("TAG", data.getExpressionType());
        assertEquals("tag", data.getSubString());
    }

    protected void assertClientChannelInfo(ClientChannelInfo clientChannelInfo, String group) {
        assertEquals(LanguageCode.JAVA, clientChannelInfo.getLanguage());
        assertEquals(CLIENT_ID, clientChannelInfo.getClientId());
        assertTrue(clientChannelInfo.getChannel() instanceof GrpcClientChannel);
        GrpcClientChannel channel = (GrpcClientChannel) clientChannelInfo.getChannel();
        assertThat(clientChannelInfo.getRegistration()).isNotNull().isSameAs(channel.getRegistration());
        assertEquals(REMOTE_ADDR, channel.getRemoteAddress());
        assertEquals(LOCAL_ADDR, channel.getLocalAddress());
    }

    @Test
    public void testProducerNotifyClientTermination() throws Throwable {
        ProxyContext context = createContext();
        String anotherTopic = "anotherTopic";

        Settings settings = Settings.newBuilder()
            .setClientType(ClientType.PRODUCER)
            .setPublishing(Publishing.newBuilder()
                .addTopics(Resource.newBuilder().setName(TOPIC).build())
                .addTopics(Resource.newBuilder().setName(anotherTopic).build())
                .build())
            .build();
        ArgumentCaptor<String> topicArgumentCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<ClientChannelInfo> channelInfoArgumentCaptor = ArgumentCaptor.forClass(ClientChannelInfo.class);
        when(this.metadataService.getTopicMessageType(any(), anyString())).thenReturn(TopicMessageType.NORMAL);

        this.sendClientTelemetry(context, settings);
        this.sendProducerHeartbeat(context);

        NotifyClientTerminationResponse response = this.clientActivity.notifyClientTermination(
            context,
            NotifyClientTerminationRequest.newBuilder()
                .build()
        ).get();

        assertEquals(Code.OK, response.getStatus().getCode());
        verify(this.messagingProcessor, times(2)).unRegisterProducer(any(), topicArgumentCaptor.capture(),
            channelInfoArgumentCaptor.capture());
        assertThat(topicArgumentCaptor.getAllValues()).containsExactly(TOPIC, anotherTopic);
        assertThat(channelInfoArgumentCaptor.getAllValues().get(0))
            .isSameAs(channelInfoArgumentCaptor.getAllValues().get(1));
        assertClientChannelInfo(channelInfoArgumentCaptor.getValue(), TOPIC);
    }

    @Test
    public void testConsumerNotifyClientTermination() throws Throwable {
        ProxyContext context = createContext();

        ArgumentCaptor<ClientChannelInfo> channelInfoArgumentCaptor = ArgumentCaptor.forClass(ClientChannelInfo.class);
        doNothing().when(this.messagingProcessor).unRegisterConsumer(any(), anyString(), channelInfoArgumentCaptor.capture());

        this.sendConsumerTelemetry(context);
        this.sendConsumerHeartbeat(context);

        NotifyClientTerminationResponse response = this.clientActivity.notifyClientTermination(
            context,
            NotifyClientTerminationRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName(CONSUMER_GROUP).build())
                .build()
        ).get();

        assertEquals(Code.OK, response.getStatus().getCode());
        ClientChannelInfo clientChannelInfo = channelInfoArgumentCaptor.getValue();
        assertClientChannelInfo(clientChannelInfo, CONSUMER_GROUP);
    }

    @Test
    public void testErrorConsumerGroupName() throws Throwable {
        ProxyContext context = createContext();
        try {
            this.sendClientTelemetry(
                context,
                Settings.newBuilder()
                    .setClientType(ClientType.PUSH_CONSUMER)
                    .setSubscription(Subscription.newBuilder()
                        .addSubscriptions(SubscriptionEntry.newBuilder()
                            .setExpression(FilterExpression.newBuilder()
                                .setExpression("tag")
                                .setType(FilterType.TAG)
                                .build())
                            .setTopic(Resource.newBuilder().setName(TOPIC).build())
                            .build())
                        .build())
                    .build()).get();
            fail();
        } catch (ExecutionException e) {
            StatusRuntimeException exception = (StatusRuntimeException) e.getCause();
            assertEquals(Status.Code.INVALID_ARGUMENT, exception.getStatus().getCode());
        }
    }

    @Test
    public void testErrorProducerConfig() throws Throwable {
        ProxyContext context = createContext();
        try {
            this.sendClientTelemetry(
                context,
                Settings.newBuilder()
                    .setClientType(ClientType.PRODUCER)
                    .setPublishing(Publishing.newBuilder()
                        .addTopics(Resource.newBuilder().setName("()").build())
                        .build())
                    .build()).get();
            fail();
        } catch (ExecutionException e) {
            StatusRuntimeException exception = (StatusRuntimeException) e.getCause();
            assertEquals(Status.Code.INVALID_ARGUMENT, exception.getStatus().getCode());
        }
    }

    @Test
    public void testEmptySettings() throws Throwable {
        ProxyContext context = createContext();
        try {
            this.sendClientTelemetry(
                context,
                Settings.getDefaultInstance()).get();
            fail();
        } catch (ExecutionException e) {
            StatusRuntimeException exception = (StatusRuntimeException) e.getCause();
            assertEquals(Status.Code.INVALID_ARGUMENT, exception.getStatus().getCode());
            assertEquals("there is no publishing or subscription data in settings", exception.getStatus().getDescription());
        }
    }

    @Test
    public void testEmptyProducerSettings() throws Throwable {
        ProxyContext context = createContext();
        TelemetryCommand command = this.sendClientTelemetry(
            context,
            Settings.newBuilder()
                .setClientType(ClientType.PRODUCER)
                .setPublishing(Publishing.getDefaultInstance())
                .build()).get();
        assertTrue(command.hasSettings());
        assertTrue(command.getSettings().hasPublishing());
        assertEquals(Code.OK, sendProducerHeartbeat(context).getStatus().getCode());
        assertThat(grpcChannelManager.getChannel(context.getSessionKey())).isNull();
    }

    @Test
    public void testReportThreadStackTrace() {
        this.clientActivity = new ClientActivity(this.messagingProcessor, this.grpcClientSettingsManager, grpcChannelManagerMock);
        String jstack = "jstack";
        String nonce = "123";
        when(grpcChannelManagerMock.getAndRemoveResponseFuture(anyString())).thenReturn((CompletableFuture) runningInfoFutureMock);
        ProxyContext context = createContext();
        ContextStreamObserver<TelemetryCommand> streamObserver = clientActivity.telemetry(new StreamObserver<TelemetryCommand>() {
            @Override
            public void onNext(TelemetryCommand value) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
            }
        });
        streamObserver.onNext(context, TelemetryCommand.newBuilder()
            .setThreadStackTrace(ThreadStackTrace.newBuilder()
                .setThreadStackTrace(jstack)
                .setNonce(nonce)
                .build())
            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
            .build());
        verify(runningInfoFutureMock, times(1)).complete(runningInfoArgumentCaptor.capture());
        ProxyRelayResult<ConsumerRunningInfo> result = runningInfoArgumentCaptor.getValue();
        assertThat(result.getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(result.getResult().getJstack()).isEqualTo(jstack);
    }

    @Test
    public void testReportVerifyMessageResult() {
        this.clientActivity = new ClientActivity(this.messagingProcessor, this.grpcClientSettingsManager, grpcChannelManagerMock);
        String nonce = "123";
        when(grpcChannelManagerMock.getAndRemoveResponseFuture(anyString())).thenReturn((CompletableFuture) resultFutureMock);
        ProxyContext context = createContext();
        ContextStreamObserver<TelemetryCommand> streamObserver = clientActivity.telemetry(new StreamObserver<TelemetryCommand>() {
            @Override
            public void onNext(TelemetryCommand value) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
            }
        });
        streamObserver.onNext(context, TelemetryCommand.newBuilder()
            .setVerifyMessageResult(VerifyMessageResult.newBuilder()
                .setNonce(nonce)
                .build())
            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
            .build());
        verify(resultFutureMock, times(1)).complete(resultArgumentCaptor.capture());
        ProxyRelayResult<ConsumeMessageDirectlyResult> result = resultArgumentCaptor.getValue();
        assertThat(result.getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(result.getResult().getConsumeResult()).isEqualTo(CMResult.CR_SUCCESS);
    }

    protected CompletableFuture<TelemetryCommand> sendClientTelemetry(ProxyContext ctx, Settings settings) {
        when(grpcClientSettingsManager.getStoredClientSettings(anyString())).thenReturn(settings);
        when(grpcClientSettingsManager.getRawClientSettings(anyString())).thenReturn(settings);
        when(grpcClientSettingsManager.prepareClientSettings(any(), any())).thenReturn(settings);
        when(grpcClientSettingsManager.getClientSettings(any(), any())).thenReturn(settings);

        CompletableFuture<TelemetryCommand> future = new CompletableFuture<>();
        StreamObserver<TelemetryCommand> responseObserver = new StreamObserver<TelemetryCommand>() {
            @Override
            public void onNext(TelemetryCommand value) {
                future.complete(value);
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {

            }
        };
        ContextStreamObserver<TelemetryCommand> requestObserver = this.clientActivity.telemetry(responseObserver);
        requestObserver.onNext(ctx, TelemetryCommand.newBuilder()
            .setSettings(settings)
            .build());
        return future;
    }

    @Test
    public void testSyncLiteSubscription_Success() {
        ProxyContext proxyContext = createContext();
        proxyContext.setClientID("client-id");
        Resource topic = Resource.newBuilder().setName("test-topic").build();
        Resource group = Resource.newBuilder().setName("test-group").build();
        SyncLiteSubscriptionRequest request = SyncLiteSubscriptionRequest.newBuilder()
            .setTopic(topic)
            .setGroup(group)
            .setAction(LiteSubscriptionAction.PARTIAL_ADD)
            .addAllLiteTopicSet(java.util.Collections.emptyList())
            .setVersion(1L)
            .build();

        when(messagingProcessor.syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(null));

        CompletableFuture<SyncLiteSubscriptionResponse> future = clientActivity.syncLiteSubscription(proxyContext, request);

        SyncLiteSubscriptionResponse response = future.join();
        assertEquals(Code.OK, response.getStatus().getCode());
    }

    @Test
    public void testSyncLiteSubscription_ValidationFailure() {
        ProxyContext proxyContext = createContext();
        Resource topic = Resource.newBuilder().setName("test-topic").build();
        Resource group = Resource.newBuilder().setName("test-group").build();
        SyncLiteSubscriptionRequest request = SyncLiteSubscriptionRequest.newBuilder()
            .setTopic(topic)
            .setGroup(group)
            .build();

        // Mock the GrpcValidator singleton
        GrpcValidator mockValidator = mock(GrpcValidator.class);
        try (MockedStatic<GrpcValidator> mocked = mockStatic(GrpcValidator.class)) {
            mocked.when(GrpcValidator::getInstance).thenReturn(mockValidator);

            doThrow(new IllegalArgumentException("Invalid topic"))
                .when(mockValidator).validateTopicAndConsumerGroup(topic, group);

            CompletableFuture<SyncLiteSubscriptionResponse> future = clientActivity.syncLiteSubscription(proxyContext, request);

            assertTrue(future.isCompletedExceptionally());
        }
    }

    @Test
    public void testSyncLiteSubscription_ProcessingFailure() {
        ProxyContext proxyContext = createContext();
        proxyContext.setClientID("client-id");
        Resource topic = Resource.newBuilder().setName("test-topic").build();
        Resource group = Resource.newBuilder().setName("test-group").build();
        SyncLiteSubscriptionRequest request = SyncLiteSubscriptionRequest.newBuilder()
            .setTopic(topic)
            .setGroup(group)
            .setAction(LiteSubscriptionAction.PARTIAL_ADD)
            .addAllLiteTopicSet(java.util.Collections.emptyList())
            .setVersion(1L)
            .build();

        CompletableFuture<Void> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Processing failed"));
        when(messagingProcessor.syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong()))
            .thenReturn(failedFuture);

        CompletableFuture<SyncLiteSubscriptionResponse> future = clientActivity.syncLiteSubscription(proxyContext, request);

        assertTrue(future.isCompletedExceptionally());
    }

    @Test
    public void testSyncLiteSubscription_NullContext() {
        Resource topic = Resource.newBuilder().setName("test-topic").build();
        Resource group = Resource.newBuilder().setName("test-group").build();
        SyncLiteSubscriptionRequest request = SyncLiteSubscriptionRequest.newBuilder()
            .setTopic(topic)
            .setGroup(group)
            .build();

        CompletableFuture<SyncLiteSubscriptionResponse> future = clientActivity.syncLiteSubscription(null, request);

        assertTrue(future.isCompletedExceptionally());
    }

    @Test
    public void testSyncLiteSubscription_NullRequest() {
        ProxyContext proxyContext = createContext();

        CompletableFuture<SyncLiteSubscriptionResponse> future = clientActivity.syncLiteSubscription(proxyContext, null);

        assertTrue(future.isCompletedExceptionally());
    }
}
