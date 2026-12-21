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

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.lite.LiteEventDispatcher;
import org.apache.rocketmq.broker.offset.MemoryConsumerOrderInfoManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class QueueLevelConsumerOrderInfoLockManagerReclaimTest {

    private static final String TOPIC = "%LMQ%$parent$lite";
    private static final String GROUP = "group";
    private static final String KEY = TOPIC + "@" + GROUP;

    private final BrokerConfig brokerConfig = new BrokerConfig();
    private final BrokerController brokerController = mock(BrokerController.class);
    private final LiteEventDispatcher dispatcher = mock(LiteEventDispatcher.class);
    private MemoryConsumerOrderInfoManager manager;

    @Before
    public void before() {
        brokerConfig.setEnableNotifyAfterPopOrderLockRelease(true);
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        when(brokerController.getLiteEventDispatcher()).thenReturn(dispatcher);
        manager = new MemoryConsumerOrderInfoManager(brokerController);
    }

    @After
    public void after() {
        manager.shutdown();
    }

    private QueueLevelConsumerManager.OrderInfo lease() {
        ConcurrentHashMap<Integer, QueueLevelConsumerManager.OrderInfo> qs = manager.getTable().get(KEY);
        return qs == null ? null : qs.get(0);
    }

    private QueueLevelConsumerManager.OrderInfo pop(long popTime, Long... offsets) {
        manager.update("attempt-" + popTime, false, TOPIC, GROUP, 0, popTime, 60_000,
            Arrays.asList(offsets), new StringBuilder());
        return lease();
    }

    @Test
    public void reclaimingTheBatchDoesNotSuppressItsLockFreeNotify() {
        long popTime = completeBatch();

        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isTrue();
        assertThat(manager.getTable()).isEmpty();
        verify(dispatcher, timeout(5_000)).dispatch(GROUP, TOPIC, 0, -1L, -1L);
    }

    @Test
    public void completingTheBatchStillNotifiesWithoutReclaim() {
        brokerConfig.setLiteOrderInfoReclaimEnable(false);
        completeBatch();

        verify(dispatcher, timeout(5_000)).dispatch(GROUP, TOPIC, 0, -1L, -1L);
        assertThat(lease().getCommitOffsetBit()).isEqualTo(1L);
    }

    private long completeBatch() {
        long popTime = System.currentTimeMillis();
        pop(popTime, 0L);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);
        assertThat(manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime)).isEqualTo(1L);
        assertThat(lease().getCommitOffsetBit()).isEqualTo(1L);
        return popTime;
    }

    @Test
    public void unfinishedBatchKeepsItsNotify() {
        long popTime = System.currentTimeMillis();
        pop(popTime, 0L, 1L);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);

        // Partial ack: the batch still blocks, so its notify must survive.
        manager.commitAndNext(TOPIC, GROUP, 0, 0L, popTime);
        // Only the first of the two slots is acknowledged, so the batch is not complete.
        assertThat(lease().getCommitOffsetBit()).isEqualTo(1L);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);
    }

    @Test
    public void newBatchKeepsItsOwnNotifyAfterTheOldOneCompleted() {
        long popTime = completeBatch();

        QueueLevelConsumerManager.OrderInfo newBatch = pop(popTime + 1, 1L);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);
        // The stale reclaim of the completed batch must not touch the new batch nor its notify.
        assertThat(manager.removeIfAllAck(TOPIC, GROUP, 0, popTime)).isFalse();
        assertThat(lease()).isSameAs(newBatch);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);
    }

    @Test
    public void clearBlockLeavesAPendingNotifyThatOnlyWakesConsumers() {
        long popTime = System.currentTimeMillis();
        pop(popTime, 0L);
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);

        manager.clearBlock(TOPIC, GROUP, 0);
        assertThat(lease()).isNull();
        // The notify only wakes consumers and holds no batch, so the removed batch is not kept alive.
        assertThat(manager.getConsumerOrderInfoLockManager().getTimeoutMap()).hasSize(1);
    }
}
