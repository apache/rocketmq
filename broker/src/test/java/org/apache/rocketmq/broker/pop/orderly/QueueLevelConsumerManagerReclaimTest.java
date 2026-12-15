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
package org.apache.rocketmq.broker.pop.orderly;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.pop.orderly.QueueLevelConsumerManager.OrderInfo;
import org.apache.rocketmq.broker.subscription.SubscriptionGroupManager;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.TopicConfig;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Timely reclamation of a fully acknowledged batch: explicit all-ack judgement, popTime-matched
 * conditional removal and atomic coordination with update() installing new batches.
 */
public class QueueLevelConsumerManagerReclaimTest {

    private static final String TOPIC = "%LMQ%$T#parent#0001$sthr_abc";
    private static final String GROUP = "G#group";
    private static final String KEY = TOPIC + "@" + GROUP;

    private static OrderInfo lease(QueueLevelConsumerManager manager, int queueId) {
        ConcurrentHashMap<Integer, OrderInfo> qs = manager.getTable().get(KEY);
        return qs == null ? null : qs.get(queueId);
    }

    private static OrderInfo pop(QueueLevelConsumerManager manager, long popTime, List<Long> offsets) {
        manager.update("attempt-" + popTime, false, TOPIC, GROUP, 0, popTime, 60_000, offsets, new StringBuilder());
        return lease(manager, 0);
    }

    @Test
    public void ackingLastSlotFirstKeepsLease() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        OrderInfo batch = pop(manager, popTime, Arrays.asList(10L, 11L, 12L));

        // Out-of-order ack: only the last slot is acknowledged, the batch is NOT complete.
        assertThat(manager.commitAndNext(TOPIC, GROUP, 0, 12L, popTime)).isEqualTo(10L);
        assertThat(batch.isAllAck()).isFalse();
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isFalse();
        assertThat(lease(manager, 0)).isSameAs(batch);
        assertThat(manager.checkBlock("other", TOPIC, GROUP, 0, 60_000)).isTrue();
    }

    @Test
    public void lastUnackedAckReclaimsAndConvergesEmptyContainer() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        OrderInfo batch = pop(manager, popTime, Arrays.asList(10L, 11L, 12L));

        assertThat(manager.commitAndNext(TOPIC, GROUP, 0, 11L, popTime)).isEqualTo(10L);
        assertThat(manager.commitAndNext(TOPIC, GROUP, 0, 12L, popTime)).isEqualTo(10L);
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isFalse();
        // Acking the last unfinished message completes the batch and yields the contiguous offset.
        assertThat(manager.commitAndNext(TOPIC, GROUP, 0, 10L, popTime)).isEqualTo(13L);
        assertThat(batch.isAllAck()).isTrue();
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isTrue();
        assertThat(manager.getTable()).isEmpty();
        // Cold queries after reclamation must not rebuild the container.
        assertThat(manager.checkBlock("other", TOPIC, GROUP, 0, 60_000)).isFalse();
        assertThat(manager.checkBlock(null, TOPIC, GROUP, 0, 60_000)).isFalse();
        assertThat(manager.getTable()).isEmpty();
    }

    @Test
    public void partialAckIsNeverReclaimed() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        OrderInfo batch = pop(manager, popTime, Arrays.asList(0L, 1L));
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        assertThat(batch.isAllAck()).isFalse();
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isFalse();
        assertThat(manager.getTable().get(KEY)).hasSize(1);
    }

    @Test
    public void reclaimOnlyRemovesTheBatchOfTheSamePopTime() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        OrderInfo oldBatch = pop(manager, popTime, Arrays.asList(0L));
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        assertThat(oldBatch.isAllAck()).isTrue();

        // A new batch is installed before the reclaim of the old one runs.
        OrderInfo newBatch = pop(manager, popTime + 1, Arrays.asList(1L));
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isFalse();
        assertThat(lease(manager, 0)).isSameAs(newBatch);
        assertThat(manager.checkBlock("other", TOPIC, GROUP, 0, 60_000)).isTrue();
    }

    @Test
    public void reclaimKeepsSiblingQueueAndOuterEntry() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        manager.update("a1", false, TOPIC, GROUP, 0, popTime, 60_000, Arrays.asList(0L), new StringBuilder());
        manager.update("a2", false, TOPIC, GROUP, 1, popTime, 60_000, Arrays.asList(0L), new StringBuilder());
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isTrue();
        assertThat(manager.getTable().get(KEY)).containsOnlyKeys(1);
    }

    @Test
    public void reclaimOnMissingKeyOrUnknownPopTimeIsSafe() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, System.currentTimeMillis())).isFalse();
        long popTime = System.currentTimeMillis();
        pop(manager, popTime, Arrays.asList(0L));
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime + 1)).isFalse();
        assertThat(manager.getTable().get(KEY)).hasSize(1);
    }

    @Test
    public void updateStillMergesRedeliveryCountAfterAtomicChange() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        pop(manager, popTime, Arrays.asList(5L));
        OrderInfo redelivered = pop(manager, popTime + 1, Arrays.asList(5L));
        assertThat(redelivered.getOffsetConsumedCount()).containsEntry(5L, 1);
        // Same attemptId re-entry keeps the previous count map semantics.
        manager.update("attempt-" + (popTime + 1), false, TOPIC, GROUP, 0, popTime + 2, 60_000,
            Arrays.asList(5L), new StringBuilder());
        assertThat(lease(manager, 0).getOffsetConsumedCount()).containsEntry(5L, 1);
    }

    @Test
    public void allAckIsJudgedByTheWholeSlotMask() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        OrderInfo batch = pop(manager, popTime, Arrays.asList(0L, 1L, 2L));
        assertThat(batch.isAllAck()).isFalse();
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        manager.commitAndNext(TOPIC, GROUP, 0, 2L, popTime);
        assertThat(batch.isAllAck()).isFalse();
        manager.commitAndNext(TOPIC, GROUP, 0, 1L, popTime);
        assertThat(batch.isAllAck()).isTrue();

        // A batch wider than the mask can never be judged complete.
        List<Long> wide = new ArrayList<>();
        for (long offset = 0; offset <= Long.SIZE; offset++) {
            wide.add(offset);
        }
        OrderInfo wideBatch = pop(manager, popTime + 1, wide);
        wideBatch.setCommitOffsetBit(-1L);
        assertThat(wideBatch.isAllAck()).isFalse();
    }

    private static BrokerController brokerForCleanup() {
        BrokerConfig brokerConfig = new BrokerConfig();
        brokerConfig.setEnableNotifyAfterPopOrderLockRelease(false);
        BrokerController brokerController = mock(BrokerController.class);
        TopicConfigManager topicConfigManager = mock(TopicConfigManager.class);
        SubscriptionGroupManager groupManager = mock(SubscriptionGroupManager.class);
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);
        when(brokerController.getSubscriptionGroupManager()).thenReturn(groupManager);
        when(topicConfigManager.selectTopicConfig(TOPIC)).thenReturn(new TopicConfig(TOPIC));
        when(groupManager.containsSubscriptionGroup(GROUP)).thenReturn(true);
        return brokerController;
    }

    @Test
    public void autoCleanKeepsReplacementContainerAfterReclaim() {
        BrokerController brokerController = brokerForCleanup();
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager(brokerController);
        long popTime = System.currentTimeMillis();
        pop(manager, popTime, Arrays.asList(0L));
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        ConcurrentHashMap<Integer, OrderInfo> completed = manager.getTable().get(KEY);
        when(brokerController.getTopicConfigManager().selectTopicConfig(TOPIC)).thenAnswer(invocation -> {
            assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isTrue();
            pop(manager, popTime + 1, Arrays.asList(1L));
            return new TopicConfig(TOPIC);
        });

        manager.autoClean();

        assertThat(completed).isEmpty();
        assertThat(lease(manager, 0)).isNotNull();
        assertThat(lease(manager, 0).getPopTime()).isEqualTo(popTime + 1);
    }

    @Test
    public void autoCleanKeepsContainerFilledAfterEmptyCheck() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager(brokerForCleanup());
        long popTime = System.currentTimeMillis();
        ConcurrentHashMap<Integer, OrderInfo> container = new ConcurrentHashMap<Integer, OrderInfo>() {
            @Override
            public boolean isEmpty() {
                boolean empty = super.isEmpty();
                if (empty) {
                    pop(manager, popTime, Arrays.asList(0L));
                }
                return empty;
            }
        };
        manager.getTable().put(KEY, container);

        manager.autoClean();

        assertThat(manager.getTable().get(KEY)).isSameAs(container);
        assertThat(lease(manager, 0).getPopTime()).isEqualTo(popTime);
    }

    @Test
    public void autoCleanRemovesContainerThatStaysEmpty() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager(brokerForCleanup());
        manager.getTable().put(KEY, new ConcurrentHashMap<>());

        manager.autoClean();

        assertThat(manager.getTable()).isEmpty();
    }

    @Test
    public void concurrentReclaimAndUpdateNeverLoseNewBatch() throws Exception {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        long basePopTime = System.currentTimeMillis();
        try {
            for (int round = 0; round < 500; round++) {
                long popTime = basePopTime + round;
                OrderInfo batch = pop(manager, popTime, Arrays.asList((long) round));
                manager.commitAndNext(TOPIC, GROUP, 0, round, popTime);
                assertThat(batch.isAllAck()).isTrue();

                CountDownLatch start = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(2);
                long nextPopTime = popTime + 1;
                long nextOffset = round + 1;
                pool.submit(() -> {
                    try {
                        start.await();
                        manager.removeIfAllAck(TOPIC, GROUP, 0, popTime);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                pool.submit(() -> {
                    try {
                        start.await();
                        pop(manager, nextPopTime, Arrays.asList(nextOffset));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                start.countDown();
                assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();

                // Whatever the interleaving, the new batch must survive in the live table.
                OrderInfo current = lease(manager, 0);
                assertThat(current).isNotNull();
                assertThat(current.getPopTime()).isEqualTo(nextPopTime);
                assertThat(manager.getTable()).hasSize(1);
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
