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
package org.apache.rocketmq.client.impl.consumer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.rebalance.AllocateMessageQueueAveragely;
import org.apache.rocketmq.client.consumer.store.OffsetStore;
import org.apache.rocketmq.client.consumer.store.ReadOffsetType;
import org.apache.rocketmq.client.consumer.store.RemoteBrokerOffsetStore;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.impl.FindBrokerResult;
import org.apache.rocketmq.client.impl.MQAdminImpl;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.client.impl.factory.MQClientInstance;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.body.LockBatchRequestBody;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.MockitoJUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class RebalancePushImplTest {
    @Spy
    private DefaultMQPushConsumerImpl defaultMQPushConsumer = new DefaultMQPushConsumerImpl(new DefaultMQPushConsumer("RebalancePushImplTest"), null);
    @Mock
    private MQClientInstance mqClientInstance;
    private OffsetStore offsetStore = mock(OffsetStore.class);
    private String consumerGroup = "CID_RebalancePushImplTest";
    private String topic = "TopicA";
    private MessageQueue mq = new MessageQueue("topic1", "broker1", 0);
    private MessageQueue retryMq = new MessageQueue(MixAll.RETRY_GROUP_TOPIC_PREFIX + "group", "broker1", 0);
    private DefaultMQPushConsumerImpl consumerImpl = mock(DefaultMQPushConsumerImpl.class);
    private RebalancePushImpl rebalanceImpl = new RebalancePushImpl(consumerImpl);
    private DefaultMQPushConsumer consumer = new DefaultMQPushConsumer();
    private MQClientInstance client = mock(MQClientInstance.class);
    private MQAdminImpl admin = mock(MQAdminImpl.class);

    public RebalancePushImplTest() {
        when(consumerImpl.getDefaultMQPushConsumer()).thenReturn(consumer);
        when(consumerImpl.getOffsetStore()).thenReturn(offsetStore);
        rebalanceImpl.setmQClientFactory(client);
        when(client.getMQAdminImpl()).thenReturn(admin);
    }

    @Test
    public void testLockRpcUsesDefaultTimeout() throws Exception {
        assertLockRpcTimeout(1000);
    }

    @Test
    public void testLockRpcUsesConfiguredTimeout() throws Exception {
        consumer.setLockRpcTimeoutMillis(2500);
        assertLockRpcTimeout(2500);
    }

    @Test
    public void testLockRpcTimeoutMustBePositive() {
        assertThatThrownBy(() -> consumer.setLockRpcTimeoutMillis(0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> consumer.setLockRpcTimeoutMillis(-1))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private void assertLockRpcTimeout(long expectedTimeout) throws Exception {
        String address = "127.0.0.1:10911";
        MQClientAPIImpl api = mock(MQClientAPIImpl.class);
        when(client.getMQClientAPIImpl()).thenReturn(api);
        when(client.getBrokerNameFromMessageQueue(mq)).thenReturn(mq.getBrokerName());
        when(client.findBrokerAddressInSubscribe(mq.getBrokerName(), MixAll.MASTER_ID, true))
            .thenReturn(new FindBrokerResult(address, false));
        when(api.lockBatchMQ(eq(address), any(LockBatchRequestBody.class), anyLong()))
            .thenReturn(Collections.singleton(mq));
        rebalanceImpl.getProcessQueueTable().put(mq, new ProcessQueue());

        assertThat(rebalanceImpl.lock(mq)).isTrue();
        rebalanceImpl.lockAll();

        verify(api, times(2)).lockBatchMQ(eq(address), any(LockBatchRequestBody.class), eq(expectedTimeout));
    }

    private RebalancePushImpl newRebalance(MessageModel model) {
        RebalancePushImpl rebalance = new RebalancePushImpl(consumerGroup, model,
            new AllocateMessageQueueAveragely(), client, consumerImpl);
        rebalance.getSubscriptionInner().put(topic, new SubscriptionData());
        when(client.getClientId()).thenReturn("client");
        if (model == MessageModel.CLUSTERING) {
            when(client.findConsumerIdList(topic, consumerGroup)).thenReturn(Collections.singletonList("client"));
        }
        return rebalance;
    }

    private MQClientAPIImpl mockLockApi() {
        MQClientAPIImpl api = mock(MQClientAPIImpl.class);
        when(client.getMQClientAPIImpl()).thenReturn(api);
        return api;
    }

    @Test
    public void testInitialLockBatchesOnlyNewQueuesByResolvedBroker() throws Exception {
        consumer.setLockRpcTimeoutMillis(2500);
        RebalancePushImpl rebalance = newRebalance(MessageModel.CLUSTERING);
        MQClientAPIImpl api = mockLockApi();
        MessageQueue existing = new MessageQueue(topic, "logical", 0);
        MessageQueue first = new MessageQueue(topic, "logical", 1);
        MessageQueue second = new MessageQueue(topic, "logical", 2);
        MessageQueue third = new MessageQueue(topic, "logical", 3);
        ProcessQueue original = new ProcessQueue();
        rebalance.getProcessQueueTable().put(existing, original);
        rebalance.getTopicSubscribeInfoTable().put(topic, new HashSet<>(Arrays.asList(existing, first, second, third)));
        when(client.getBrokerNameFromMessageQueue(first)).thenReturn("a");
        when(client.getBrokerNameFromMessageQueue(second)).thenReturn("a");
        when(client.getBrokerNameFromMessageQueue(third)).thenReturn("b");
        when(client.findBrokerAddressInSubscribe("a", MixAll.MASTER_ID, true))
            .thenReturn(new FindBrokerResult("addrA", false));
        when(client.findBrokerAddressInSubscribe("b", MixAll.MASTER_ID, true))
            .thenReturn(new FindBrokerResult("addrB", false));
        when(api.lockBatchMQ(anyString(), any(), anyLong())).thenAnswer(invocation ->
            invocation.<LockBatchRequestBody>getArgument(1).getMqSet());

        assertThat(rebalance.doRebalance(true)).isTrue();
        assertThat(rebalance.doRebalance(true)).isTrue();
        verify(api, times(2)).lockBatchMQ(anyString(), any(), eq(2500L));
        Set<MessageQueue> expected = new HashSet<>(Arrays.asList(first, second));
        verify(api).lockBatchMQ(eq("addrA"), argThat(body -> consumerGroup.equals(body.getConsumerGroup())
            && "client".equals(body.getClientId()) && body.getMqSet().equals(expected)), eq(2500L));
        verify(api).lockBatchMQ(eq("addrB"), argThat(body -> body.getMqSet().equals(Collections.singleton(third))), eq(2500L));
        verify(client, never()).getBrokerNameFromMessageQueue(existing);
        assertThat(rebalance.getProcessQueueTable().get(existing)).isSameAs(original);
        verify(consumerImpl, times(3)).executePullRequestLater(any(), eq(500L));
        verify(client, never()).rebalanceLater(anyLong());
    }

    @Test
    public void testInitialLockPartialSuccessAndBrokerFailure() throws Exception {
        RebalancePushImpl rebalance = newRebalance(MessageModel.CLUSTERING);
        MQClientAPIImpl api = mockLockApi();
        MessageQueue ok = new MessageQueue(topic, "a", 0);
        MessageQueue busy = new MessageQueue(topic, "a", 1);
        MessageQueue failed = new MessageQueue(topic, "b", 0);
        MessageQueue missing = new MessageQueue(topic, "c", 0);
        rebalance.getTopicSubscribeInfoTable().put(topic, new HashSet<>(Arrays.asList(ok, busy, failed, missing)));
        when(client.getBrokerNameFromMessageQueue(any())).thenAnswer(invocation ->
            invocation.<MessageQueue>getArgument(0).getBrokerName());
        when(client.findBrokerAddressInSubscribe("a", MixAll.MASTER_ID, true))
            .thenReturn(new FindBrokerResult("addrA", false));
        when(client.findBrokerAddressInSubscribe("b", MixAll.MASTER_ID, true))
            .thenReturn(new FindBrokerResult("addrB", false));
        when(client.findBrokerAddressInSubscribe("c", MixAll.MASTER_ID, true))
            .thenReturn(null, new FindBrokerResult("addrC", false));
        when(api.lockBatchMQ(eq("addrA"), any(), anyLong()))
            .thenReturn(Collections.singleton(ok)).thenReturn(Collections.singleton(busy));
        when(api.lockBatchMQ(eq("addrB"), any(), anyLong()))
            .thenThrow(new RuntimeException("unavailable")).thenReturn(Collections.singleton(failed));
        when(api.lockBatchMQ(eq("addrC"), any(), anyLong())).thenReturn(Collections.singleton(missing));

        assertThat(rebalance.doRebalance(true)).isFalse();
        assertThat(rebalance.getProcessQueueTable()).containsOnlyKeys(ok);
        assertThat(rebalance.getProcessQueueTable().get(ok).isLocked()).isTrue();
        verify(api, times(2)).lockBatchMQ(anyString(), any(), eq(1000L));
        verify(consumerImpl).executePullRequestLater(argThat(request -> ok.equals(request.getMessageQueue())), eq(500L));

        assertThat(rebalance.doRebalance(true)).isTrue();
        verify(api).lockBatchMQ(eq("addrA"), argThat(body -> body.getMqSet().equals(Collections.singleton(busy))), eq(1000L));
        verify(consumerImpl, times(4)).executePullRequestLater(any(), eq(500L));
        verify(client).rebalanceLater(500);
    }

    /**
     * Records lock requests and offset reads in order, and runs a hook while the first two offsets are being read.
     */
    private class InitialLockScenario {
        private final MQClientAPIImpl api = mockLockApi();
        private final Map<MessageQueue, String> route = new HashMap<>();
        private final Map<String, String> masterAddrs = new HashMap<>();
        private final List<String> events = new ArrayList<>();
        private final List<MessageQueue> reads = new ArrayList<>();
        private final List<Set<MessageQueue>> lockRequests = new ArrayList<>();
        private final AtomicLong clockSkew = new AtomicLong();
        private boolean renewGranted = true;
        private long lockCost = 0;
        private Runnable onFirstRead = () -> { };
        private Runnable onSecondRead = () -> { };
        private RebalancePushImpl rebalance;

        InitialLockScenario(String... brokers) throws Exception {
            for (int i = 0; i < brokers.length; i++) {
                route.put(new MessageQueue(topic, "logical", i), brokers[i]);
            }
            when(client.getClientId()).thenReturn("client");
            when(client.getBrokerNameFromMessageQueue(any())).thenAnswer(invocation ->
                route.get(invocation.<MessageQueue>getArgument(0)));
            when(client.findBrokerAddressInSubscribe(anyString(), eq(MixAll.MASTER_ID), anyBoolean()))
                .thenAnswer(invocation -> new FindBrokerResult(
                    masterAddrs.getOrDefault(invocation.getArgument(0), invocation.getArgument(0)), false));
            when(api.lockBatchMQ(anyString(), any(), anyLong())).thenAnswer(invocation -> {
                Set<MessageQueue> requested =
                    new HashSet<>(invocation.<LockBatchRequestBody>getArgument(1).getMqSet());
                events.add("lock:" + invocation.getArgument(0));
                lockRequests.add(requested);
                clockSkew.addAndGet(lockCost);
                return lockRequests.size() == 1 || renewGranted ? requested : Collections.emptySet();
            });
        }

        boolean rebalance() {
            rebalance = new RebalancePushImpl(consumerGroup, MessageModel.CLUSTERING,
                new AllocateMessageQueueAveragely(), client, consumerImpl) {
                @Override
                long now() {
                    return super.now() + clockSkew.get();
                }

                @Override
                public long computePullFromWhereWithException(MessageQueue mq) {
                    events.add("read:" + route.get(mq));
                    reads.add(mq);
                    if (reads.size() == 1) {
                        onFirstRead.run();
                    } else if (reads.size() == 2) {
                        onSecondRead.run();
                    }
                    return 0;
                }
            };
            rebalance.getSubscriptionInner().put(topic, new SubscriptionData());
            rebalance.getTopicSubscribeInfoTable().put(topic, new HashSet<>(route.keySet()));
            when(client.findConsumerIdList(topic, consumerGroup)).thenReturn(Collections.singletonList("client"));
            return rebalance.doRebalance(true);
        }
    }

    private boolean removeWhileConsuming(InitialLockScenario scenario, MessageQueue queue) {
        when(consumerImpl.isConsumeOrderly()).thenReturn(true);
        when(consumerImpl.messageModel()).thenReturn(MessageModel.CLUSTERING);
        ProcessQueue pq = scenario.rebalance.getProcessQueueTable().get(queue);
        pq.setDropped(true);
        pq.getConsumeLock().readLock().lock();
        try {
            return scenario.rebalance.removeUnnecessaryMessageQueue(queue, pq);
        } finally {
            pq.getConsumeLock().readLock().unlock();
        }
    }

    @Test
    public void testInitialBatchLockDoesNotForceUnlockActiveQueue() throws Exception {
        InitialLockScenario scenario = new InitialLockScenario("a", "a");
        // Below the renewal threshold, so the second queue is initialized with a lock that is already 4.5s old.
        scenario.onFirstRead = () -> scenario.clockSkew.addAndGet(4500);
        assertThat(scenario.rebalance()).isTrue();
        assertThat(scenario.lockRequests).hasSize(1);
        MessageQueue second = scenario.reads.get(1);

        scenario.clockSkew.addAndGet(16000);
        assertThat(removeWhileConsuming(scenario, second)).isFalse();
        verify(scenario.api, never()).unlockBatchMQ(anyString(), any(), anyLong(), anyBoolean());

        // The delay still ends 20s after the queue was initialized.
        scenario.clockSkew.addAndGet(5000);
        assertThat(removeWhileConsuming(scenario, second)).isTrue();
    }

    @Test
    public void testAgedInitialLocksRenewedInOneBatch() throws Exception {
        // Not expired yet, but a second read of the same duration would outlive the lock.
        long readCost = ProcessQueue.REBALANCE_LOCK_MAX_LIVE_TIME * 65 / 100;
        InitialLockScenario scenario = new InitialLockScenario("a", "a", "a");
        scenario.onFirstRead = () -> scenario.clockSkew.addAndGet(readCost);
        long begin = System.currentTimeMillis();
        assertThat(scenario.rebalance()).isTrue();

        assertThat(scenario.lockRequests).hasSize(2);
        assertThat(scenario.lockRequests.get(1))
            .containsExactlyInAnyOrder(scenario.reads.get(1), scenario.reads.get(2));
        for (MessageQueue renewed : scenario.lockRequests.get(1)) {
            assertThat(scenario.rebalance.getProcessQueueTable().get(renewed).getLastLockTimestamp())
                .isGreaterThanOrEqualTo(begin + readCost);
        }
    }

    @Test
    public void testQueuesSkippedWhenAgedInitialLocksCannotBeRenewed() throws Exception {
        InitialLockScenario scenario = new InitialLockScenario("a", "a", "a");
        scenario.renewGranted = false;
        scenario.onFirstRead = () -> scenario.clockSkew.addAndGet(21000);
        assertThat(scenario.rebalance()).isFalse();
        assertThat(scenario.lockRequests).hasSize(2);
        assertThat(scenario.rebalance.getProcessQueueTable()).containsOnlyKeys(scenario.reads.get(0));
        verify(client).rebalanceLater(500);
    }

    @Test
    public void testInitialLockExpiredDuringOffsetRead() throws Exception {
        long lifetime = ProcessQueue.REBALANCE_LOCK_MAX_LIVE_TIME;
        for (boolean renewGranted : new boolean[] {true, false}) {
            // Each read fits into the lifetime of the lock, and the first one is too short to cause a renewal.
            InitialLockScenario scenario = new InitialLockScenario("a", "a");
            scenario.renewGranted = renewGranted;
            scenario.onFirstRead = () -> scenario.clockSkew.addAndGet(lifetime * 12 / 100);
            scenario.onSecondRead = () -> scenario.clockSkew.addAndGet(lifetime * 94 / 100);
            long begin = System.currentTimeMillis();
            assertThat(scenario.rebalance()).isEqualTo(renewGranted);

            MessageQueue second = scenario.reads.get(1);
            assertThat(scenario.events).containsExactly("lock:a", "read:a", "read:a", "lock:a");
            assertThat(scenario.lockRequests.get(1)).containsExactly(second);
            ProcessQueue pq = scenario.rebalance.getProcessQueueTable().get(second);
            if (renewGranted) {
                assertThat(pq.getLastLockTimestamp()).isGreaterThanOrEqualTo(begin + scenario.clockSkew.get());
            } else {
                assertThat(pq).isNull();
            }
        }
        verify(client).rebalanceLater(500);
    }

    @Test
    public void testQueueRegisteredWhenInitializationOutlivesLock() throws Exception {
        long lifetime = ProcessQueue.REBALANCE_LOCK_MAX_LIVE_TIME;
        // The lock request and the read only outlive the lock together, then the read does so on its own.
        for (long readCost : new long[] {lifetime * 90 / 100, lifetime * 110 / 100}) {
            InitialLockScenario scenario = new InitialLockScenario("a");
            scenario.lockCost = lifetime * 20 / 100;
            scenario.onFirstRead = () -> scenario.clockSkew.addAndGet(readCost);
            assertThat(scenario.rebalance()).isTrue();
            assertThat(scenario.lockRequests).hasSize(2);
            assertThat(scenario.rebalance.getProcessQueueTable()).containsOnlyKeys(scenario.reads.get(0));
        }
    }

    @Test
    public void testOutdatedOffsetNotPersistedAfterLockExpired() throws Exception {
        for (boolean expired : new boolean[] {true, false}) {
            RemoteBrokerOffsetStore store = new RemoteBrokerOffsetStore(client, consumerGroup);
            when(consumerImpl.getOffsetStore()).thenReturn(store);
            InitialLockScenario scenario = new InitialLockScenario("a");
            scenario.onFirstRead = () -> {
                // Reading an offset from the broker caches it in the store.
                store.updateOffset(scenario.reads.get(0), 100, false);
                if (expired) {
                    scenario.masterAddrs.put("a", "newMaster");
                    scenario.clockSkew.addAndGet(ProcessQueue.REBALANCE_LOCK_MAX_LIVE_TIME + 1000);
                }
            };
            assertThat(scenario.rebalance()).isTrue();
            Set<MessageQueue> registered = scenario.rebalance.getProcessQueueTable().keySet();
            assertThat(registered).containsExactly(scenario.reads.get(0));

            store.persistAll(registered);
            verify(scenario.api, times(expired ? 0 : 1)).updateConsumerOffsetOneway(anyString(), any(), anyLong());
        }
    }

    @Test
    public void testInitialLockFollowsRouteChange() throws Exception {
        InitialLockScenario scenario = new InitialLockScenario("a", "a");
        scenario.onFirstRead = () -> scenario.route.replaceAll((queue, broker) -> "b");
        assertThat(scenario.rebalance()).isTrue();
        assertThat(scenario.events).containsExactly("lock:a", "read:a", "lock:b", "read:b");
        assertThat(scenario.lockRequests.get(1)).containsExactly(scenario.reads.get(1));
    }

    @Test
    public void testInitialLockNotReusedAfterMasterFailover() throws Exception {
        InitialLockScenario scenario = new InitialLockScenario("a", "a");
        scenario.renewGranted = false;
        scenario.onFirstRead = () -> scenario.masterAddrs.put("a", "newMaster");
        assertThat(scenario.rebalance()).isFalse();
        assertThat(scenario.events).containsExactly("lock:a", "read:a", "lock:newMaster");
        assertThat(scenario.rebalance.getProcessQueueTable()).containsOnlyKeys(scenario.reads.get(0));
        verify(client).rebalanceLater(500);
    }

    @Test
    public void testBrokersAreInitializedOneByOne() throws Exception {
        InitialLockScenario scenario = new InitialLockScenario("a", "b", "a", "b");
        assertThat(scenario.rebalance()).isTrue();
        String first = scenario.events.get(0).substring("lock:".length());
        String second = "a".equals(first) ? "b" : "a";
        assertThat(scenario.events).containsExactly("lock:" + first, "read:" + first, "read:" + first,
            "lock:" + second, "read:" + second, "read:" + second);
    }

    @Test
    public void testOrderlyConsumerAlwaysUsesClientRebalance() throws Exception {
        consumer.setClientRebalance(false);
        when(consumerImpl.isConsumeOrderly()).thenReturn(true);
        InitialLockScenario scenario = new InitialLockScenario("a", "a");
        assertThat(scenario.rebalance()).isTrue();
        assertThat(scenario.events).containsExactly("lock:a", "read:a", "read:a");
        verify(client, never()).queryAssignment(anyString(), anyString(), anyString(), any(), anyInt());
    }

    @Test
    public void testNoInitialLockForBroadcastOrConcurrentConsumption() {
        for (MessageModel model : MessageModel.values()) {
            RebalancePushImpl rebalance = newRebalance(model);
            rebalance.getTopicSubscribeInfoTable().put(topic, Collections.singleton(new MessageQueue(topic, "a", 0)));
            assertThat(rebalance.doRebalance(model == MessageModel.BROADCASTING)).isTrue();
        }
        verify(client, never()).getMQClientAPIImpl();
    }

    @Test
    public void testMessageQueueChanged_CountThreshold() {
        RebalancePushImpl rebalancePush = new RebalancePushImpl(consumerGroup, MessageModel.CLUSTERING,
            new AllocateMessageQueueAveragely(), mqClientInstance, defaultMQPushConsumer);
        init(rebalancePush);

        // Just set pullThresholdForQueue
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdForQueue(1024);
        Set<MessageQueue> allocateResultSet = new HashSet<>();
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 0));
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 1));
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdForQueue()).isEqualTo(1024);

        // Set pullThresholdForTopic
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdForTopic(1024);
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdForQueue()).isEqualTo(512);

        // Change message queue allocate result
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 2));
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdForQueue()).isEqualTo(341);
    }

    private void doRebalanceForcibly(RebalancePushImpl rebalancePush, Set<MessageQueue> allocateResultSet) {
        rebalancePush.topicSubscribeInfoTable.put(topic, allocateResultSet);
        rebalancePush.doRebalance(false);
        rebalancePush.messageQueueChanged(topic, allocateResultSet, allocateResultSet);
    }

    private void init(final RebalancePushImpl rebalancePush) {
        rebalancePush.getSubscriptionInner().putIfAbsent(topic, new SubscriptionData());

        rebalancePush.subscriptionInner.putIfAbsent(topic, new SubscriptionData());

        when(mqClientInstance.findConsumerIdList(anyString(), anyString())).thenReturn(Collections.singletonList(consumerGroup));
        when(mqClientInstance.getClientId()).thenReturn(consumerGroup);
        when(defaultMQPushConsumer.getOffsetStore()).thenReturn(offsetStore);
    }

    @Test
    public void testMessageQueueChanged_SizeThreshold() {
        RebalancePushImpl rebalancePush = new RebalancePushImpl(consumerGroup, MessageModel.CLUSTERING,
            new AllocateMessageQueueAveragely(), mqClientInstance, defaultMQPushConsumer);
        init(rebalancePush);

        // Just set pullThresholdSizeForQueue
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdSizeForQueue(1024);
        Set<MessageQueue> allocateResultSet = new HashSet<>();
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 0));
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 1));
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdSizeForQueue()).isEqualTo(1024);

        // Set pullThresholdSizeForTopic
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdSizeForTopic(1024);
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdSizeForQueue()).isEqualTo(512);

        // Change message queue allocate result
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 2));
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.getDefaultMQPushConsumer().getPullThresholdSizeForQueue()).isEqualTo(341);
    }

    @Test
    public void testMessageQueueChanged_ConsumerRuntimeInfo() throws MQClientException {
        RebalancePushImpl rebalancePush = new RebalancePushImpl(consumerGroup, MessageModel.CLUSTERING,
            new AllocateMessageQueueAveragely(), mqClientInstance, defaultMQPushConsumer);
        init(rebalancePush);

        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdSizeForQueue(1024);
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdForQueue(1024);
        Set<MessageQueue> allocateResultSet = new HashSet<>();
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 0));
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 1));
        doRebalanceForcibly(rebalancePush, allocateResultSet);

        defaultMQPushConsumer.setConsumeMessageService(new ConsumeMessageConcurrentlyService(defaultMQPushConsumer, null));
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForQueue")).isEqualTo("1024");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForQueue")).isEqualTo("1024");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForTopic")).isEqualTo("-1");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForTopic")).isEqualTo("-1");

        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdSizeForTopic(1024);
        defaultMQPushConsumer.getDefaultMQPushConsumer().setPullThresholdForTopic(1024);
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForQueue")).isEqualTo("512");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForQueue")).isEqualTo("512");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForTopic")).isEqualTo("1024");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForTopic")).isEqualTo("1024");

        // Change message queue allocate result
        allocateResultSet.add(new MessageQueue(topic, "BrokerA", 2));
        doRebalanceForcibly(rebalancePush, allocateResultSet);
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForQueue")).isEqualTo("341");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForQueue")).isEqualTo("341");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdSizeForTopic")).isEqualTo("1024");
        assertThat(defaultMQPushConsumer.consumerRunningInfo().getProperties().get("pullThresholdForTopic")).isEqualTo("1024");
    }

    @Test
    public void testComputePullFromWhereWithException_ne_minus1() throws MQClientException {
        for (ConsumeFromWhere where : new ConsumeFromWhere[]{
            ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET,
            ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET,
            ConsumeFromWhere.CONSUME_FROM_TIMESTAMP}) {
            consumer.setConsumeFromWhere(where);

            when(offsetStore.readOffset(any(MessageQueue.class), any(ReadOffsetType.class))).thenReturn(0L);
            assertEquals(0, rebalanceImpl.computePullFromWhereWithException(mq));
        }
    }

    @Test
    public void testComputePullFromWhereWithException_eq_minus1_last() throws MQClientException {
        when(offsetStore.readOffset(any(MessageQueue.class), any(ReadOffsetType.class))).thenReturn(-1L);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);
        when(admin.maxOffset(any(MessageQueue.class))).thenReturn(12345L);

        assertEquals(12345L, rebalanceImpl.computePullFromWhereWithException(mq));

        assertEquals(0L, rebalanceImpl.computePullFromWhereWithException(retryMq));
    }

    @Test
    public void testComputePullFromWhereWithException_eq_minus1_first() throws MQClientException {
        when(offsetStore.readOffset(any(MessageQueue.class), any(ReadOffsetType.class))).thenReturn(-1L);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        assertEquals(0, rebalanceImpl.computePullFromWhereWithException(mq));
    }

    @Test
    public void testComputePullFromWhereWithException_eq_minus1_timestamp() throws MQClientException {
        when(offsetStore.readOffset(any(MessageQueue.class), any(ReadOffsetType.class))).thenReturn(-1L);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_TIMESTAMP);
        when(admin.searchOffset(any(MessageQueue.class), anyLong())).thenReturn(12345L);
        when(admin.maxOffset(any(MessageQueue.class))).thenReturn(23456L);

        assertEquals(12345L, rebalanceImpl.computePullFromWhereWithException(mq));

        assertEquals(23456L, rebalanceImpl.computePullFromWhereWithException(retryMq));
    }

}
