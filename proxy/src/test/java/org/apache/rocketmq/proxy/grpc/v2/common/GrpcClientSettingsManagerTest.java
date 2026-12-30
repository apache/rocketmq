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

package org.apache.rocketmq.proxy.grpc.v2.common;

import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.CustomizedBackoff;
import apache.rocketmq.v2.ExponentialBackoff;
import apache.rocketmq.v2.Publishing;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.RetryPolicy;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SubscriptionEntry;
import com.google.protobuf.util.Durations;
import java.util.concurrent.CompletableFuture;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.common.lite.LiteSubscriptionDTO;
import org.apache.rocketmq.proxy.common.ContextVariable;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.common.ReceiptHandleGroupKey;
import org.apache.rocketmq.proxy.grpc.v2.BaseActivityTest;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.subscription.CustomizedRetryPolicy;
import org.apache.rocketmq.remoting.protocol.subscription.ExponentialRetryPolicy;
import org.apache.rocketmq.remoting.protocol.subscription.GroupRetryPolicyType;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class GrpcClientSettingsManagerTest extends BaseActivityTest {

    private final String clientId = "testClientId";
    private final ProxyContext ctx = ProxyContext.create().setClientID(clientId);

    @Before
    public void before() throws Throwable {
        super.before();
        grpcClientSettingsManager = spy(new GrpcClientSettingsManager(messagingProcessor));
    }

    @Test
    public void cleanOnlyTheDisconnectedSessionAcrossScans() {
        grpcClientSettingsManager.setChannelManager(grpcChannelManager);
        ProxyContext a = createContext();
        ProxyContext b = createContext();
        a.bindGrpcSession("a");
        b.bindGrpcSession("b");
        GrpcClientChannel first = grpcChannelManager.createChannel(a, CLIENT_ID);
        GrpcClientChannel second = grpcChannelManager.createChannel(b, CLIENT_ID);
        ConsumerGroupInfo group = new ConsumerGroupInfo("group");
        when(messagingProcessor.getConsumerGroupInfo(any(), anyString())).thenReturn(group);
        for (GrpcClientChannel channel : new GrpcClientChannel[] {first, second}) {
            group.getChannelInfoTable().put(channel, new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, 1));
        }
        assertNotEquals(new ReceiptHandleGroupKey(first, "group"), new ReceiptHandleGroupKey(second, "group"));
        Settings settings = Settings.newBuilder().setClientType(ClientType.PUSH_CONSUMER)
            .setSubscription(Subscription.newBuilder().setGroup(Resource.newBuilder().setName("group"))).build();
        grpcClientSettingsManager.updateClientSettings(a, a.getSessionKey(), settings);
        grpcClientSettingsManager.updateClientSettings(b, b.getSessionKey(), settings);
        grpcClientSettingsManager.onWaitEnd();
        grpcClientSettingsManager.onWaitEnd();
        assertEquals(ClientType.PUSH_CONSUMER, grpcClientSettingsManager.getClientSettings(a).getClientType());
        assertEquals(ClientType.PUSH_CONSUMER, grpcClientSettingsManager.getClientSettings(b).getClientType());
        group.getChannelInfoTable().remove(first);
        grpcClientSettingsManager.onWaitEnd();
        assertNull(grpcClientSettingsManager.getClientSettings(a));
        assertEquals(ClientType.PUSH_CONSUMER, grpcClientSettingsManager.getClientSettings(b).getClientType());
        grpcChannelManager.removeChannel(b.getSessionKey());
        grpcClientSettingsManager.onWaitEnd();
        assertNull(grpcClientSettingsManager.getClientSettings(b));
    }

    @Test
    public void testGetProducerData() {
        ProxyContext context = ProxyContext.create().withVal(ContextVariable.CLIENT_ID, CLIENT_ID);

        this.grpcClientSettingsManager.updateClientSettings(context, CLIENT_ID, Settings.newBuilder()
            .setBackoffPolicy(RetryPolicy.getDefaultInstance())
            .setPublishing(Publishing.getDefaultInstance())
            .build());
        Settings settings = this.grpcClientSettingsManager.getClientSettings(context);
        assertNotEquals(settings.getBackoffPolicy(), settings.getBackoffPolicy().getDefaultInstanceForType());
        assertNotEquals(settings.getPublishing(), settings.getPublishing().getDefaultInstanceForType());
    }

    @Test
    public void testGetSubscriptionData() {
        ProxyContext context = ProxyContext.create().withVal(ContextVariable.CLIENT_ID, CLIENT_ID);

        SubscriptionGroupConfig subscriptionGroupConfig = new SubscriptionGroupConfig();
        when(this.messagingProcessor.getSubscriptionGroupConfig(any(), any()))
            .thenReturn(subscriptionGroupConfig);

        this.grpcClientSettingsManager.updateClientSettings(context, CLIENT_ID, Settings.newBuilder()
            .setSubscription(Subscription.newBuilder()
                .setGroup(Resource.newBuilder().setName("group").build())
                .build())
            .build());

        Settings settings = this.grpcClientSettingsManager.getClientSettings(context);
        assertEquals(settings.getBackoffPolicy(), this.grpcClientSettingsManager.createDefaultConsumerSettingsBuilder().build().getBackoffPolicy());

        subscriptionGroupConfig.setRetryMaxTimes(3);
        subscriptionGroupConfig.getGroupRetryPolicy().setType(GroupRetryPolicyType.CUSTOMIZED);
        subscriptionGroupConfig.getGroupRetryPolicy().setCustomizedRetryPolicy(new CustomizedRetryPolicy(new long[] {1000}));
        settings = this.grpcClientSettingsManager.getClientSettings(context);
        assertEquals(RetryPolicy.newBuilder()
            .setMaxAttempts(4)
            .setCustomizedBackoff(CustomizedBackoff.newBuilder()
                .addNext(Durations.fromSeconds(1))
                .build())
            .build(), settings.getBackoffPolicy());

        subscriptionGroupConfig.setRetryMaxTimes(10);
        subscriptionGroupConfig.getGroupRetryPolicy().setType(GroupRetryPolicyType.EXPONENTIAL);
        subscriptionGroupConfig.getGroupRetryPolicy().setExponentialRetryPolicy(new ExponentialRetryPolicy(1000, 2000, 3));
        settings = this.grpcClientSettingsManager.getClientSettings(context);
        assertEquals(RetryPolicy.newBuilder()
            .setMaxAttempts(11)
            .setExponentialBackoff(ExponentialBackoff.newBuilder()
                .setMax(Durations.fromSeconds(2))
                .setInitial(Durations.fromSeconds(1))
                .setMultiplier(3)
                .build())
            .build(), settings.getBackoffPolicy());

        Settings settings1 = this.grpcClientSettingsManager.removeAndGetClientSettings(context);
        assertEquals(settings, settings1);

        assertNull(this.grpcClientSettingsManager.getClientSettings(context));
        assertNull(this.grpcClientSettingsManager.removeAndGetClientSettings(context));
    }

    @Test
    public void offlineLiteUsesSessionForLookupAndClientIdForRemoval() {
        ProxyContext first = createContext();
        ProxyContext second = createContext();
        first.bindGrpcSession("a");
        second.bindGrpcSession("b");
        Settings settings = Settings.newBuilder().setClientType(ClientType.LITE_PUSH_CONSUMER)
            .setSubscription(Subscription.newBuilder().setGroup(Resource.newBuilder().setName("group"))
                .addSubscriptions(SubscriptionEntry.newBuilder().setTopic(Resource.newBuilder().setName("topic"))))
            .build();
        grpcClientSettingsManager.storeClientSettings(first.getSessionKey(), settings);
        when(messagingProcessor.syncLiteSubscription(any(), any(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(null));

        grpcClientSettingsManager.offlineClientLiteSubscription(second, CLIENT_ID, null);
        verify(messagingProcessor, never()).syncLiteSubscription(any(), any(), anyLong());
        grpcClientSettingsManager.offlineClientLiteSubscription(first, CLIENT_ID, null);
        ArgumentCaptor<LiteSubscriptionDTO> removal = ArgumentCaptor.forClass(LiteSubscriptionDTO.class);
        verify(messagingProcessor).syncLiteSubscription(eq(first), removal.capture(), anyLong());
        assertEquals(CLIENT_ID, removal.getValue().getClientId());
        assertEquals("group", removal.getValue().getGroup());
        assertEquals("topic", removal.getValue().getTopic());
    }

    @Test
    public void testOfflineClientLiteSubscription_SettingsNullAndNoCachedSettings() {
        doReturn(null).when(grpcClientSettingsManager).getRawClientSettings(anyString());

        grpcClientSettingsManager.offlineClientLiteSubscription(ctx, clientId, null);

        verify(messagingProcessor, never()).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void testOfflineClientLiteSubscription_SettingsNull_CachedSettingsNotLite() {
        Settings cachedSettings = Settings.newBuilder()
            .setClientType(ClientType.PRODUCER)
            .build();
        doReturn(cachedSettings).when(grpcClientSettingsManager).getRawClientSettings(anyString());

        grpcClientSettingsManager.offlineClientLiteSubscription(ctx, clientId, null);

        verify(messagingProcessor, never()).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void testOfflineClientLiteSubscription_SettingsNotNull_NotLiteConsumer() {
        Settings settings = Settings.newBuilder()
            .setClientType(ClientType.PUSH_CONSUMER)
            .build();

        grpcClientSettingsManager.offlineClientLiteSubscription(ctx, clientId, settings);

        verify(messagingProcessor, never()).syncLiteSubscription(any(), any(), anyLong());
    }

    @Test
    public void testOfflineClientLiteSubscription_ValidLiteConsumer_Success() {
        Subscription subscription = Subscription.newBuilder()
            .setGroup(Resource.newBuilder().setName("testGroup").build())
            .addSubscriptions(SubscriptionEntry.newBuilder()
                .setTopic(Resource.newBuilder().setName("testTopic").build())
                .build())
            .build();

        Settings settings = Settings.newBuilder()
            .setClientType(ClientType.LITE_PUSH_CONSUMER)
            .setSubscription(subscription)
            .build();

        when(messagingProcessor.syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(null));

        grpcClientSettingsManager.offlineClientLiteSubscription(ctx, clientId, settings);

        verify(messagingProcessor, times(1)).syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong());
    }

    @Test
    public void testOfflineClientLiteSubscription_ValidLiteConsumer_SyncThrowsException() {
        Subscription subscription = Subscription.newBuilder()
            .setGroup(Resource.newBuilder().setName("testGroup").build())
            .addSubscriptions(SubscriptionEntry.newBuilder()
                .setTopic(Resource.newBuilder().setName("testTopic").build())
                .build())
            .build();

        Settings settings = Settings.newBuilder()
            .setClientType(ClientType.LITE_PUSH_CONSUMER)
            .setSubscription(subscription)
            .build();

        CompletableFuture<Void> future = new CompletableFuture<>();
        future.completeExceptionally(new RuntimeException("Simulated error"));
        when(messagingProcessor.syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong()))
            .thenReturn(future);

        grpcClientSettingsManager.offlineClientLiteSubscription(ctx, clientId, settings);

        verify(messagingProcessor, times(1)).syncLiteSubscription(any(), any(LiteSubscriptionDTO.class), anyLong());
    }
}
