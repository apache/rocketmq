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

package org.apache.rocketmq.proxy.grpc.v2.consumer;

import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.FilterExpression;
import apache.rocketmq.v2.FilterType;
import apache.rocketmq.v2.HeartbeatRequest;
import apache.rocketmq.v2.MessageQueue;
import apache.rocketmq.v2.NotifyClientTerminationRequest;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.ReceiveMessageResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SubscriptionEntry;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.JsonFormat;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.client.consumer.PopResult;
import org.apache.rocketmq.client.consumer.PopStatus;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.grpc.v2.BaseActivityTest;
import org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.processor.PopMessageResultFilter;
import org.apache.rocketmq.proxy.processor.channel.ChannelProtocolType;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoteConsumerRecoveryTest extends BaseActivityTest {
    private static final String GROUP = "group";
    private static final String TOPIC = "topic";
    private final ConsumerGroupInfo group = new ConsumerGroupInfo(GROUP);
    private final ReceiveMessageRequest request = ReceiveMessageRequest.newBuilder()
        .setGroup(Resource.newBuilder().setName(GROUP))
        .setMessageQueue(MessageQueue.newBuilder().setTopic(Resource.newBuilder().setName(TOPIC)))
        .setFilterExpression(FilterExpression.newBuilder().setType(FilterType.TAG).setExpression("*"))
        .setInvisibleDuration(Durations.fromSeconds(60)).setLongPollingTimeout(Durations.fromSeconds(3)).build();
    private DefaultGrpcMessagingActivity activity;
    private ProxyContext ctx;
    private String hash;

    @Before
    public void before() throws Throwable {
        super.before();
        activity = new DefaultGrpcMessagingActivity(messagingProcessor) { };
        ctx = createContext();
        ctx.bindGrpcSession("alice");
        hash = GrpcClientChannel.sessionKeyHash(ctx.getSessionKey());
        SubscriptionGroupConfig config = new SubscriptionGroupConfig();
        config.setConsumeMessageOrderly(true);
        config.setRetryMaxTimes(2);
        when(messagingProcessor.getConsumerGroupInfo(any(), eq(GROUP))).thenReturn(group);
        when(messagingProcessor.getSubscriptionGroupConfig(any(), eq(GROUP))).thenReturn(config);
        when(messagingProcessor.prepareConsumerRegistration(any(), eq(GROUP), any(), any(), any(),
            eq(Collections.emptySet()), eq(false))).thenReturn(info -> group.getChannelInfoTable().put(info.getChannel(), info));
        when(messagingProcessor.popMessage(any(), any(), anyString(), anyString(), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), anyBoolean(), any(), isNull(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(new PopResult(PopStatus.NO_NEW_MSG, Collections.emptyList())));
    }

    @After
    public void closeChannels() throws Exception {
        activity.getGrpcChannelManager().shutdown();
        grpcChannelManager.shutdown();
    }

    private ClientChannelInfo addRemote(String session, String ownerHash, ClientType type, String topic) throws Exception {
        Settings settings = Settings.newBuilder().setClientType(type).setRequestTimeout(Durations.fromSeconds(3))
            .setSubscription(Subscription.newBuilder().setGroup(request.getGroup())
                .setLongPollingTimeout(request.getLongPollingTimeout())
                .addSubscriptions(SubscriptionEntry.newBuilder().setTopic(Resource.newBuilder().setName(topic))
                    .setExpression(request.getFilterExpression()))).build();
        RemoteChannel remote = new RemoteChannel("peer", REMOTE_ADDR, LOCAL_ADDR, ChannelProtocolType.GRPC_V2,
            JsonFormat.printer().print(settings), session, null, ownerHash);
        ClientChannelInfo info = new ClientChannelInfo(RemoteChannel.decode(remote.encode()), CLIENT_ID, LanguageCode.JAVA, 5);
        group.getChannelInfoTable().put(info.getChannel(), info);
        return info;
    }

    @Test
    public void pushConsumerUsesGroupFifoAndRetryLimit() throws Exception {
        recover(ClientType.PUSH_CONSUMER);
    }

    @Test
    public void simpleConsumerCanPopWithoutTelemetry() throws Exception {
        recover(ClientType.SIMPLE_CONSUMER);
    }

    private void recover(ClientType type) throws Exception {
        ClientChannelInfo remote = addRemote("session", hash, type, TOPIC);
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        ArgumentCaptor<PopMessageResultFilter> filter = ArgumentCaptor.forClass(PopMessageResultFilter.class);
        ArgumentCaptor<SubscriptionData> subscription = ArgumentCaptor.forClass(SubscriptionData.class);
        verify(messagingProcessor).popMessage(eq(ctx), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
            anyLong(), anyInt(), subscription.capture(), eq(true), filter.capture(), isNull(), anyLong());

        GrpcClientChannel local = activity.getGrpcChannelManager().getChannel(ctx.getSessionKey());
        assertTrue(local.getRegistration() instanceof GrpcClientChannel.LocalConsumerRegistration);
        assertSame(local.getRegistration(), group.findChannel(local).getRegistration());
        assertSame(remote, group.findChannel(remote.getChannel()));
        assertFalse(local.isOpen());
        assertEquals(type, ((GrpcClientChannel.LocalConsumerRegistration) local.getRegistration()).type);
        assertNull(activity.getGrpcClientSettingsManager().getStoredClientSettings(ctx.getSessionKey()));

        MessageExt message = new MessageExt();
        message.setReconsumeTimes(2);
        assertEquals(PopMessageResultFilter.FilterResult.MATCH,
            filter.getValue().filterMessage(ctx, GROUP, subscription.getValue(), message));
        message.setReconsumeTimes(3);
        assertEquals(PopMessageResultFilter.FilterResult.TO_DLQ,
            filter.getValue().filterMessage(ctx, GROUP, subscription.getValue(), message));
    }

    @Test
    public void missingPollingTimeoutUsesTrustedRequestTimeoutEvenAfterHeartbeat() throws Exception {
        addRemote("session", hash, ClientType.SIMPLE_CONSUMER, TOPIC);
        activity.heartbeat(ctx, heartbeat(ClientType.SIMPLE_CONSUMER)).join();
        activity.receiveMessage(ctx, request.toBuilder().clearLongPollingTimeout().build(), mock(ServerCallStreamObserver.class));
        verify(messagingProcessor).popMessage(eq(ctx), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
            eq(8500L), anyInt(), any(), eq(true), any(), isNull(), eq(10000L));
    }

    @Test
    public void heartbeatAloneCannotSupplyMissingTimeout() {
        activity.heartbeat(ctx, heartbeat(ClientType.PUSH_CONSUMER)).join();
        activity.receiveMessage(ctx, request.toBuilder().clearLongPollingTimeout().build(), mock(ServerCallStreamObserver.class));
        assertNull(activity.getGrpcClientSettingsManager().getClientSettings(ctx));
        assertTrue(group.getAllChannel().isEmpty());
    }

    @Test
    public void missingGroupConfigCannotRegister() throws Exception {
        addRemote("session", hash, ClientType.SIMPLE_CONSUMER, TOPIC);
        when(messagingProcessor.getSubscriptionGroupConfig(any(), eq(GROUP))).thenReturn(null);
        assertNoRecovery();
    }

    @Test
    public void aclDisabledCanReceiveBeforeLocalHeartbeat() throws Exception {
        ctx = createContext().setNamespace("from-header");
        addRemote(null, null, ClientType.PUSH_CONSUMER, TOPIC);
        RemoteChannel remoting = new RemoteChannel("peer", REMOTE_ADDR, LOCAL_ADDR, ChannelProtocolType.REMOTING, null);
        group.getChannelInfoTable().put(remoting, new ClientChannelInfo(remoting, CLIENT_ID, LanguageCode.JAVA, 5));
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        verify(messagingProcessor).popMessage(eq(ctx), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), eq(true), any(), isNull(), anyLong());
    }

    @Test
    public void anonymousRequestWithAuthenticationEnabledCannotUseUnsignedRemote() throws Exception {
        ctx = createContext();
        ConfigurationManager.getAuthConfig().setAuthenticationEnabled(true);
        addRemote("session", null, ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    @Test
    public void authorizationAloneDoesNotEnableLegacyRemoteLookup() throws Exception {
        ctx = createContext();
        ConfigurationManager.getAuthConfig().setAuthorizationEnabled(true);
        addRemote(null, null, ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    private HeartbeatRequest heartbeat(ClientType type) {
        return HeartbeatRequest.newBuilder().setGroup(request.getGroup()).setClientType(type).build();
    }

    @Test
    public void reconnectUsesRemoteOrOwnHeartbeatAndFencesPreviousTermination() throws Exception {
        ClientChannelInfo remote = addRemote("session", hash, ClientType.PUSH_CONSUMER, TOPIC);
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        GrpcClientChannel channel = activity.getGrpcChannelManager().getChannel(ctx.getSessionKey());
        ProxyContext second = createContext().setRemoteAddress("192.168.0.1:8081");
        second.bindGrpcSession("alice");
        activity.receiveMessage(second, request, mock(ServerCallStreamObserver.class));
        assertSame(channel.getRegistration(), group.findChannel(channel).getRegistration());
        assertEquals(Code.OK, activity.heartbeat(second, heartbeat(ClientType.PUSH_CONSUMER)).join().getStatus().getCode());
        group.getChannelInfoTable().remove(remote.getChannel());
        ProxyContext third = createContext().setRemoteAddress("192.168.0.1:8082");
        third.bindGrpcSession("alice");
        activity.receiveMessage(third, request, mock(ServerCallStreamObserver.class));
        assertNull(activity.getGrpcClientSettingsManager().getClientSettings(third));
        assertEquals(Code.OK, activity.heartbeat(third, heartbeat(ClientType.PUSH_CONSUMER)).join().getStatus().getCode());
        activity.heartbeat(second, heartbeat(ClientType.PUSH_CONSUMER)).join();
        assertEquals(second.getRemoteAddress(), ((GrpcClientChannel.LocalConsumerRegistration) channel.getRegistration()).connection);
        activity.receiveMessage(third, request, mock(ServerCallStreamObserver.class));
        verify(messagingProcessor).popMessage(eq(third), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), eq(true), any(), isNull(), anyLong());
        activity.notifyClientTermination(second, NotifyClientTerminationRequest.newBuilder().setGroup(request.getGroup()).build()).join();
        assertSame(channel, activity.getGrpcChannelManager().getChannel(third.getSessionKey()));
        assertEquals(Code.OK, activity.heartbeat(third, heartbeat(ClientType.PUSH_CONSUMER)).join().getStatus().getCode());
    }

    @Test
    public void reconnectBeforeFirstReceiveRequiresOwnMatchingHeartbeat() {
        activity.heartbeat(ctx, heartbeat(ClientType.SIMPLE_CONSUMER)).join();
        GrpcClientChannel channel = activity.getGrpcChannelManager().getChannel(ctx.getSessionKey());
        Object expiring = channel.getRegistration();
        ProxyContext next = createContext().setRemoteAddress("192.168.0.1:8081");
        next.bindGrpcSession("alice");
        activity.heartbeat(next, heartbeat(ClientType.PUSH_CONSUMER)).join();
        activity.receiveMessage(next, request, mock(ServerCallStreamObserver.class));
        assertTrue(group.getAllChannel().isEmpty());
        activity.heartbeat(next, heartbeat(ClientType.SIMPLE_CONSUMER)).join();
        assertNotSame(expiring, channel.getRegistration());
        activity.receiveMessage(next, request, mock(ServerCallStreamObserver.class));
        verify(messagingProcessor).popMessage(eq(next), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), eq(true), any(), isNull(), anyLong());
    }

    @Test
    public void parallelReceivesOnOneReconnectShareOnlyTheCompletedRegistration() throws Exception {
        addRemote("session", hash, ClientType.PUSH_CONSUMER, TOPIC);
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        ProxyContext first = createContext().setRemoteAddress("192.168.0.1:8081");
        ProxyContext second = createContext().setRemoteAddress(first.getRemoteAddress());
        first.bindGrpcSession("alice");
        second.bindGrpcSession("alice");
        when(messagingProcessor.getSubscriptionGroupConfig(first, GROUP)).thenAnswer(call -> {
            activity.receiveMessage(second, request, mock(ServerCallStreamObserver.class));
            return new SubscriptionGroupConfig();
        });
        activity.receiveMessage(first, request, mock(ServerCallStreamObserver.class));
        for (ProxyContext receive : new ProxyContext[] {first, second}) {
            verify(messagingProcessor).popMessage(eq(receive), any(), eq(GROUP), eq(TOPIC), anyInt(), anyLong(),
                anyLong(), anyInt(), any(), anyBoolean(), any(), isNull(), anyLong());
        }
    }

    @Test
    public void expiredReconnectHeartbeatCannotReplaceActiveRegistration() throws Exception {
        ClientChannelInfo remote = addRemote("session", hash, ClientType.SIMPLE_CONSUMER, TOPIC);
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        group.getChannelInfoTable().remove(remote.getChannel());
        GrpcClientChannel channel = activity.getGrpcChannelManager().getChannel(ctx.getSessionKey());
        Object current = channel.getRegistration();
        ProxyContext next = createContext().setRemoteAddress("192.168.0.1:8081");
        next.bindGrpcSession("alice");
        ConfigurationManager.getProxyConfig().setChannelExpiredTimeout(0);
        activity.heartbeat(next, heartbeat(ClientType.SIMPLE_CONSUMER)).join();
        activity.receiveMessage(next, request, mock(ServerCallStreamObserver.class));
        assertNull(activity.getGrpcClientSettingsManager().getClientSettings(next));
        assertSame(current, channel.getRegistration());
        assertSame(current, group.findChannel(channel).getRegistration());
    }

    @Test
    public void registrationFailureCompletesReceiveWithoutPop() throws Exception {
        addRemote("session", hash, ClientType.SIMPLE_CONSUMER, TOPIC);
        when(messagingProcessor.prepareConsumerRegistration(any(), eq(GROUP), any(), any(), any(), any(), eq(false)))
            .thenReturn(info -> { throw new IllegalStateException("registration failed"); });
        ServerCallStreamObserver<ReceiveMessageResponse> observer = mock(ServerCallStreamObserver.class);
        activity.receiveMessage(ctx, request, observer);
        ArgumentCaptor<ReceiveMessageResponse> error = ArgumentCaptor.forClass(ReceiveMessageResponse.class);
        verify(observer).onNext(error.capture());
        verify(observer).onCompleted();
        assertEquals(Code.INTERNAL_SERVER_ERROR, error.getValue().getStatus().getCode());
        assertNull(activity.getGrpcChannelManager().getChannel(ctx.getSessionKey()));
        verify(messagingProcessor, never()).popMessage(any(), any(), any(), any(), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), anyBoolean(), any(), any(), anyLong());
    }

    @Test
    public void remoteRemovedDuringGroupLookupCannotRegister() throws Exception {
        ClientChannelInfo remote = addRemote("session", hash, ClientType.PUSH_CONSUMER, TOPIC);
        when(messagingProcessor.getSubscriptionGroupConfig(any(), eq(GROUP))).thenAnswer(call -> {
            group.getChannelInfoTable().remove(remote.getChannel());
            return new SubscriptionGroupConfig();
        });
        assertNoRecovery();
        assertTrue(group.getChannelInfoTable().isEmpty());
    }

    @Test
    public void expiredRemoteCannotRegister() throws Exception {
        addRemote("session", hash, ClientType.PUSH_CONSUMER, TOPIC).setLastUpdateTimestamp(0);
        assertNoRecovery();
    }

    @Test
    public void missingHashCannotRegister() throws Exception {
        addRemote("session", null, ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    @Test
    public void missingSessionIdCannotRegister() throws Exception {
        addRemote(null, hash, ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    @Test
    public void anotherPrincipalCannotSupplySettingsForSameClientId() throws Exception {
        ProxyContext other = createContext();
        other.bindGrpcSession("bob");
        addRemote("session", GrpcClientChannel.sessionKeyHash(other.getSessionKey()), ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    @Test
    public void multipleMatchingSessionsCannotRegister() throws Exception {
        addRemote("first", hash, ClientType.PUSH_CONSUMER, TOPIC);
        addRemote("second", hash, ClientType.PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    @Test
    public void unsubscribedTopicCannotRegister() throws Exception {
        addRemote("session", hash, ClientType.PUSH_CONSUMER, "other");
        assertNoRecovery();
    }

    @Test
    public void liteConsumerCannotRegister() throws Exception {
        addRemote("session", hash, ClientType.LITE_PUSH_CONSUMER, TOPIC);
        assertNoRecovery();
    }

    private void assertNoRecovery() {
        activity.receiveMessage(ctx, request, mock(ServerCallStreamObserver.class));
        verify(messagingProcessor, never()).popMessage(any(), any(), any(), any(), anyInt(), anyLong(),
            anyLong(), anyInt(), any(), anyBoolean(), any(), any(), anyLong());
        assertTrue(group.getAllChannel().stream().allMatch(RemoteChannel.class::isInstance));
        assertNull(activity.getGrpcClientSettingsManager().getStoredClientSettings(ctx.getSessionKey()));
    }
}
