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

package org.apache.rocketmq.broker.client;

import com.google.common.collect.ImmutableSet;
import io.netty.channel.Channel;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.client.net.Broker2Client;
import org.apache.rocketmq.broker.filter.ConsumerFilterManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.heartbeat.ConsumeType;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;
import org.apache.rocketmq.store.stats.BrokerStatsManager;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.rocketmq.remoting.protocol.heartbeat.ConsumeType.CONSUME_PASSIVELY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ConsumerManagerTest {

    private ClientChannelInfo clientChannelInfo;

    @Mock
    private Channel channel;

    private ConsumerManager consumerManager;

    @Mock
    private BrokerController brokerController;

    private final BrokerConfig brokerConfig = new BrokerConfig();

    private static final String GROUP = "DEFAULT_GROUP";

    private static final String CLIENT_ID = "1";

    private static final int VERSION = 1;

    private static final String TOPIC = "DEFAULT_TOPIC";

    @Before
    public void before() {
        clientChannelInfo = new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, VERSION);
        DefaultConsumerIdsChangeListener defaultConsumerIdsChangeListener = new DefaultConsumerIdsChangeListener(brokerController);
        BrokerStatsManager brokerStatsManager = new BrokerStatsManager(brokerConfig);
        consumerManager = spy(new ConsumerManager(defaultConsumerIdsChangeListener, brokerStatsManager, brokerConfig));
        ConsumerFilterManager consumerFilterManager = mock(ConsumerFilterManager.class);
        when(brokerController.getConsumerFilterManager()).thenReturn(consumerFilterManager);
    }

    @Test
    public void compensateBasicConsumerInfoTest() {
        ConsumerGroupInfo consumerGroupInfo = consumerManager.getConsumerGroupInfo(GROUP, true);
        assertThat(consumerGroupInfo).isNull();

        consumerManager.compensateBasicConsumerInfo(GROUP, ConsumeType.CONSUME_ACTIVELY, MessageModel.BROADCASTING);
        consumerGroupInfo = consumerManager.getConsumerGroupInfo(GROUP, true);
        assertThat(consumerGroupInfo).isNotNull();
        assertThat(consumerGroupInfo.getConsumeType()).isEqualTo(ConsumeType.CONSUME_ACTIVELY);
        assertThat(consumerGroupInfo.getMessageModel()).isEqualTo(MessageModel.BROADCASTING);
    }

    @Test
    public void compensateSubscribeDataTest() {
        ConsumerGroupInfo consumerGroupInfo = consumerManager.getConsumerGroupInfo(GROUP, true);
        assertThat(consumerGroupInfo).isNull();

        consumerManager.compensateSubscribeData(GROUP, TOPIC, new SubscriptionData(TOPIC, SubscriptionData.SUB_ALL));
        consumerGroupInfo = consumerManager.getConsumerGroupInfo(GROUP, true);
        assertThat(consumerGroupInfo).isNotNull();
        assertThat(consumerGroupInfo.getSubscriptionTable().size()).isEqualTo(1);
        SubscriptionData subscriptionData = consumerGroupInfo.getSubscriptionTable().get(TOPIC);
        assertThat(subscriptionData).isNotNull();
        assertThat(subscriptionData.getTopic()).isEqualTo(TOPIC);
        assertThat(subscriptionData.getSubString()).isEqualTo(SubscriptionData.SUB_ALL);
    }

    @Test
    public void registerConsumerTest() {
        register();
        final Set<SubscriptionData> subList = new HashSet<>();
        SubscriptionData subscriptionData = new SubscriptionData(TOPIC, "*");
        subList.add(subscriptionData);
        consumerManager.registerConsumer(GROUP, clientChannelInfo, CONSUME_PASSIVELY,
            MessageModel.BROADCASTING, ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET, subList, true);
        verify(consumerManager, never()).callConsumerIdsChangeListener(eq(ConsumerGroupEvent.CHANGE), any(), any());
        assertThat(consumerManager.getConsumerTable().get(GROUP)).isNotNull();
    }

    @Test
    public void unregisterConsumerTest() {
        // register
        register();

        // unregister
        consumerManager.unregisterConsumer(GROUP, clientChannelInfo, true);
        verify(consumerManager, never()).callConsumerIdsChangeListener(eq(ConsumerGroupEvent.CHANGE), any(), any());
        assertThat(consumerManager.getConsumerTable().get(GROUP)).isNull();
    }

    @Test
    public void findChannelTest() {
        register();
        final ClientChannelInfo consumerManagerChannel = consumerManager.findChannel(GROUP, CLIENT_ID);
        assertThat(consumerManagerChannel).isNotNull();
    }

    @Test
    public void findSubscriptionDataTest() {
        register();
        final SubscriptionData subscriptionData = consumerManager.findSubscriptionData(GROUP, TOPIC);
        assertThat(subscriptionData).isNotNull();
    }

    @Test
    public void findSubscriptionDataCountTest() {
        register();
        final int count = consumerManager.findSubscriptionDataCount(GROUP);
        assertTrue(count > 0);
    }

    @Test
    public void findSubscriptionTest() {
        SubscriptionData subscriptionData = consumerManager.findSubscriptionData(GROUP, TOPIC, true);
        assertThat(subscriptionData).isNull();

        consumerManager.compensateSubscribeData(GROUP, TOPIC, new SubscriptionData(TOPIC, SubscriptionData.SUB_ALL));
        subscriptionData = consumerManager.findSubscriptionData(GROUP, TOPIC, true);
        assertThat(subscriptionData).isNotNull();
        assertThat(subscriptionData.getTopic()).isEqualTo(TOPIC);
        assertThat(subscriptionData.getSubString()).isEqualTo(SubscriptionData.SUB_ALL);

        subscriptionData = consumerManager.findSubscriptionData(GROUP, TOPIC, false);
        assertThat(subscriptionData).isNull();
    }

    @Test
    public void scanNotActiveChannelTest() {
        register();
        clientChannelInfo.setLastUpdateTimestamp(System.currentTimeMillis() - brokerConfig.getChannelExpiredTimeout() * 2);
        consumerManager.scanNotActiveChannel();
        assertThat(consumerManager.getConsumerTable().size()).isEqualTo(0);
        verify(channel).close();
    }

    @Test
    public void scanKeepsRenewedConsumer() throws Exception {
        Object registration = new Object();
        assertScanKeepsRegistration(registration, registration);
    }

    @Test
    public void scanKeepsReboundConsumer() throws Exception {
        assertScanKeepsRegistration(new Object(), new Object());
    }

    @Test
    public void scanKeepsRenewedRemotingConsumer() throws Exception {
        assertScanKeepsRegistration(null, null);
    }

    private void assertScanKeepsRegistration(Object previous, Object current) throws Exception {
        clientChannelInfo = spy(new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, VERSION, previous));
        register();
        clientChannelInfo.setLastUpdateTimestamp(0);
        CountDownLatch observed = new CountDownLatch(1);
        CountDownLatch renewed = new CountDownLatch(1);
        doAnswer(invocation -> {
            long timestamp = (long) invocation.callRealMethod();
            observed.countDown();
            assertTrue(renewed.await(5, TimeUnit.SECONDS));
            return timestamp;
        }).when(clientChannelInfo).getLastUpdateTimestamp();
        CompletableFuture<Void> scan = CompletableFuture.runAsync(consumerManager::scanNotActiveChannel);
        ClientChannelInfo heartbeat = new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, VERSION, current);
        try {
            assertTrue(observed.await(5, TimeUnit.SECONDS));
            consumerManager.registerConsumerWithoutSub(GROUP, heartbeat, CONSUME_PASSIVELY,
                MessageModel.BROADCASTING, ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET, false);
        } finally {
            renewed.countDown();
        }
        scan.get(5, TimeUnit.SECONDS);
        assertThat(consumerManager.findChannel(GROUP, channel)).isSameAs(previous == current ? clientChannelInfo : heartbeat);
        verify(channel, never()).close();
        verify(consumerManager, never()).callConsumerIdsChangeListener(eq(ConsumerGroupEvent.CLIENT_UNREGISTER),
            eq(GROUP), any(), any());
    }

    @Test
    public void scanKeepsRecreatedGroup() {
        clientChannelInfo = spy(clientChannelInfo);
        register();
        ClientChannelInfo replacement = new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, VERSION, new Object());
        doAnswer(invocation -> {
            consumerManager.unregisterConsumer(GROUP, clientChannelInfo, false);
            consumerManager.registerConsumerWithoutSub(GROUP, replacement, CONSUME_PASSIVELY,
                MessageModel.BROADCASTING, ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET, false);
            return 0L;
        }).when(clientChannelInfo).getLastUpdateTimestamp();
        consumerManager.scanNotActiveChannel();
        assertThat(consumerManager.findChannel(GROUP, channel)).isSameAs(replacement);
        verify(channel, never()).close();
    }

    @Test
    public void scanNotActiveChannelRacingUnregisterTest() {
        clientChannelInfo = spy(clientChannelInfo);
        register();
        AtomicInteger clientUnregisterCount = new AtomicInteger();
        consumerManager.appendConsumerIdsChangeListener(new ConsumerIdsChangeListener() {
            @Override
            public void handle(ConsumerGroupEvent event, String group, Object... args) {
                if (event == ConsumerGroupEvent.CLIENT_UNREGISTER) {
                    clientUnregisterCount.incrementAndGet();
                }
            }

            @Override
            public void shutdown() {
            }
        });
        AtomicBoolean raced = new AtomicBoolean();
        doAnswer(invocation -> {
            if (raced.compareAndSet(false, true)) {
                consumerManager.unregisterConsumer(GROUP, clientChannelInfo, false);
            }
            return 0L;
        }).when(clientChannelInfo).getLastUpdateTimestamp();
        consumerManager.scanNotActiveChannel();
        assertEquals(1, clientUnregisterCount.get());
        assertThat(consumerManager.getConsumerTable().size()).isEqualTo(0);
        verify(channel, never()).close();
    }

    @Test
    public void queryTopicConsumeByWhoTest() {
        register();
        final HashSet<String> consumeGroup = consumerManager.queryTopicConsumeByWho(TOPIC);
        assertFalse(consumeGroup.isEmpty());
        assertThat(consumerManager.queryTopicConsumeByWho(TOPIC)).isEqualTo(ImmutableSet.of(GROUP));
    }

    @Test
    public void doChannelCloseEventTest() {
        consumerManager.doChannelCloseEvent("127.0.0.1", channel);
        verify(consumerManager, never()).callConsumerIdsChangeListener(eq(ConsumerGroupEvent.CHANGE), any(), any());
        assertEquals(0, consumerManager.getConsumerTable().size());
    }

    private void register() {
        // register
        final Set<SubscriptionData> subList = new HashSet<>();
        SubscriptionData subscriptionData = new SubscriptionData(TOPIC, "*");
        subList.add(subscriptionData);
        consumerManager.registerConsumer(GROUP, clientChannelInfo, CONSUME_PASSIVELY,
            MessageModel.BROADCASTING, ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET, subList, true);
    }

    @Test
    public void removeExpireConsumerGroupInfo() {
        SubscriptionData subscriptionData = new SubscriptionData(TOPIC, SubscriptionData.SUB_ALL);
        subscriptionData.setSubVersion(System.currentTimeMillis() - brokerConfig.getSubscriptionExpiredTimeout() * 2);
        consumerManager.compensateSubscribeData(GROUP, TOPIC, subscriptionData);
        consumerManager.compensateSubscribeData(GROUP, TOPIC + "_1", new SubscriptionData(TOPIC, SubscriptionData.SUB_ALL));
        consumerManager.removeExpireConsumerGroupInfo();
        assertThat(consumerManager.getConsumerGroupInfo(GROUP, true)).isNotNull();
        assertThat(consumerManager.findSubscriptionData(GROUP, TOPIC)).isNull();
        assertThat(consumerManager.findSubscriptionData(GROUP, TOPIC + "_1")).isNotNull();
    }
    
    @Test
    public void testRegisterConsumerWithoutSub() {
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        Broker2Client broker2Client = mock(Broker2Client.class);
        when(brokerController.getBroker2Client()).thenReturn(broker2Client);
        ConsumerGroupInfo groupInfo = new ConsumerGroupInfo(GROUP, CONSUME_PASSIVELY,
                MessageModel.CLUSTERING, ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        SubscriptionData subscriptionData = new SubscriptionData(TOPIC, "*");
        groupInfo.getSubscriptionTable().put(TOPIC, subscriptionData);
        consumerManager.getConsumerTable().put(GROUP, groupInfo);
        
        consumerManager.registerConsumerWithoutSub(GROUP,
                clientChannelInfo,
                CONSUME_PASSIVELY,
                MessageModel.CLUSTERING,
                ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET,
                true);
        
        Set<String> actual = consumerManager.queryTopicConsumeByWho(TOPIC);
        assertThat(actual).contains(GROUP);
        assertThat(actual).doesNotContain(TOPIC);
    }
}
