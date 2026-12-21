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
package org.apache.rocketmq.broker.processor;

import io.netty.channel.Channel;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.lite.AbstractLiteLifecycleManager;
import org.apache.rocketmq.broker.lite.LiteEventDispatcher;
import org.apache.rocketmq.broker.offset.ConsumerOffsetManager;
import org.apache.rocketmq.broker.pop.orderly.QueueLevelConsumerManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.common.lite.LiteUtil;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.AckMessageRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.ExtraInfoUtil;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Acceptance of lite OrderInfo timely reclamation on the ackLite path: full-ack reclaim after a
 * normal offset commit, stale-handle isolation (including reset to an earlier position), and
 * baseline parity when the switch is off.
 */
public class AckMessageProcessorLiteReclaimTest {

    private static final String TOPIC = "FooBar";
    private static final String GROUP = "FooBarGroup";
    private static final String LITE_TOPIC = "liteTopic";
    private static final String LMQ = LiteUtil.toLmqName(TOPIC, LITE_TOPIC);

    private BrokerController brokerController;
    private AckMessageProcessor ackMessageProcessor;
    private QueueLevelConsumerManager orderInfoManager;
    private ConsumerOffsetManager consumerOffsetManager;
    private LiteEventDispatcher liteEventDispatcher;
    private Channel channel;

    @Before
    public void before() {
        brokerController = Mockito.spy(new BrokerController(
            new BrokerConfig(), new NettyServerConfig(), new NettyClientConfig(), new MessageStoreConfig()));
        brokerController.getBrokerConfig().setLiteOrderInfoReclaimEnable(true);

        SubscriptionGroupConfig groupConfig = new SubscriptionGroupConfig();
        groupConfig.setGroupName(GROUP);
        groupConfig.setLiteBindTopic(TOPIC);
        brokerController.getSubscriptionGroupManager().getSubscriptionGroupTable().put(GROUP, groupConfig);

        AbstractLiteLifecycleManager liteLifecycleManager = mock(AbstractLiteLifecycleManager.class);
        when(liteLifecycleManager.getMaxOffsetInQueue(LMQ)).thenReturn(100L);
        doReturn(liteLifecycleManager).when(brokerController).getLiteLifecycleManager();

        liteEventDispatcher = mock(LiteEventDispatcher.class);
        doReturn(liteEventDispatcher).when(brokerController).getLiteEventDispatcher();

        PopLiteMessageProcessor popLiteMessageProcessor = new PopLiteMessageProcessor(brokerController, liteEventDispatcher);
        doReturn(popLiteMessageProcessor).when(brokerController).getPopLiteMessageProcessor();
        orderInfoManager = popLiteMessageProcessor.getConsumerOrderInfoManager();
        consumerOffsetManager = brokerController.getConsumerOffsetManager();
        channel = mock(Channel.class);
        ackMessageProcessor = new AckMessageProcessor(brokerController);
    }

    @After
    public void after() {
        if (orderInfoManager != null) {
            orderInfoManager.shutdown();
        }
    }

    private void pop(long popTime, List<Long> offsets) {
        orderInfoManager.update("attempt-" + popTime, false, LMQ, GROUP, 0, popTime, 60_000, offsets, new StringBuilder());
    }

    private QueueLevelConsumerManager.OrderInfo lease() {
        ConcurrentHashMap<Integer, QueueLevelConsumerManager.OrderInfo> qs =
            orderInfoManager.getTable().get(LMQ + "@" + GROUP);
        return qs == null ? null : qs.get(0);
    }

    private int ack(long ackOffset, long popTime) {
        AckMessageRequestHeader requestHeader = new AckMessageRequestHeader();
        requestHeader.setConsumerGroup(GROUP);
        requestHeader.setTopic(TOPIC);
        requestHeader.setLiteTopic(LITE_TOPIC);
        requestHeader.setQueueId(0);
        requestHeader.setOffset(ackOffset);
        requestHeader.setExtraInfo(ExtraInfoUtil.buildExtraInfo(0, popTime, 60_000L,
            KeyBuilder.POP_ORDER_REVIVE_QUEUE, TOPIC, "brokerName", 0));
        // Same initial response as processRequest: early no-op returns keep SUCCESS.
        RemotingCommand response = RemotingCommand.createResponseCommand(ResponseCode.SUCCESS, null);
        ackMessageProcessor.ackLite(requestHeader, null, response, channel);
        return response.getCode();
    }

    private long offset() {
        return consumerOffsetManager.queryOffset(GROUP, LMQ, 0);
    }

    @Test
    public void switchOffKeepsBaselineBehavior() {
        brokerController.getBrokerConfig().setLiteOrderInfoReclaimEnable(false);
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L, 1L, 2L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(ack(1, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(ack(2, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(3L);
        // Baseline: the completed batch stays until the 24h autoClean.
        assertThat(lease()).isNotNull();

        // Baseline missing-OrderInfo fallback still commits ackOffset + 1.
        orderInfoManager.clearBlock(LMQ, GROUP, 0);
        assertThat(ack(10, popTime + 1)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(11L);
    }

    @Test
    public void fullAckReclaimsAfterOffsetCommitAndWakesNextBatch() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L, 1L, 2L));

        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(lease()).isNotNull();

        // Out-of-order ack of the last slot: batch not complete, lease kept, offset unchanged.
        assertThat(ack(2, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(lease()).isNotNull();

        // Acking the last unfinished message completes the batch: offset committed, lease reclaimed.
        assertThat(ack(1, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(3L);
        assertThat(orderInfoManager.getTable()).isEmpty();
        verify(liteEventDispatcher).dispatch(GROUP, LMQ, 0, 3L, -1L);
    }

    @Test
    public void duplicateLastAckDoesNotChangeOffsetOrRecreateLease() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(orderInfoManager.getTable()).isEmpty();

        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(orderInfoManager.getTable()).isEmpty();
        verify(liteEventDispatcher, times(1)).dispatch(GROUP, LMQ, 0, 1L, -1L);
    }

    @Test
    public void staleHandleAfterResetDoesNotAdvanceOrSkip() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L, 1L, 2L));
        ack(0, popTime);
        ack(1, popTime);
        ack(2, popTime);
        assertThat(offset()).isEqualTo(3L);
        assertThat(orderInfoManager.getTable()).isEmpty();

        // Reset to an earlier position, then a new batch is popped from there.
        consumerOffsetManager.commitOffset("ResetOffset", GROUP, LMQ, 0, 0L);
        long newPopTime = popTime + 10;
        pop(newPopTime, Arrays.asList(0L, 1L));

        // Old handles (ackOffset >= current offset, OrderInfo of the old batch gone) must be no-ops:
        // no offset commit, no lease creation, no modification of the new batch.
        assertThat(ack(2, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(0L);
        QueueLevelConsumerManager.OrderInfo newBatch = lease();
        assertThat(newBatch).isNotNull();
        assertThat(newBatch.getPopTime()).isEqualTo(newPopTime);
        assertThat(newBatch.getCommitOffsetBit()).isZero();

        // The new batch is acked strictly with its own popTime and slots.
        assertThat(ack(0, newPopTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(ack(1, newPopTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(2L);
        assertThat(orderInfoManager.getTable()).isEmpty();
    }

    @Test
    public void staleHandleWithoutNewBatchDoesNotAdvanceResetOffset() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L, 1L));
        ack(0, popTime);
        ack(1, popTime);
        assertThat(offset()).isEqualTo(2L);
        assertThat(orderInfoManager.getTable()).isEmpty();

        consumerOffsetManager.commitOffset("ResetOffset", GROUP, LMQ, 0, 0L);
        assertThat(ack(1, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(0L);
        assertThat(orderInfoManager.getTable()).isEmpty();
        // Only the completing ack dispatched; the stale ack after reset must not dispatch again.
        verify(liteEventDispatcher, times(1)).dispatch(GROUP, LMQ, 0, 2L, -1L);
    }

    @Test
    public void pendingResetSkipsCommitAndReclaim() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L));
        consumerOffsetManager.assignResetOffset(LMQ, GROUP, 0, 0L);

        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        // Reset coordination path: no offset commit by ack, and the completed batch is not reclaimed.
        assertThat(offset()).isEqualTo(0L);
        assertThat(lease()).isNotNull();
    }

    @Test
    public void missingLeaseIsSuccessNoOpWhenEnabled() {
        assertThat(ack(0, System.currentTimeMillis())).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(-1L);
        assertThat(orderInfoManager.getTable()).isEmpty();
        verify(liteEventDispatcher, never()).dispatch(Mockito.anyString(), Mockito.anyString(),
            Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
    }

    @Test
    public void popTimeMismatchIsSuccessNoOp() {
        long popTime = System.currentTimeMillis();
        pop(popTime + 1, Arrays.asList(0L, 1L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(-1L);
        assertThat(lease().getCommitOffsetBit()).isZero();
    }

    @Test
    public void newBatchSlotValidationStillStrict() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(5L, 6L));
        assertThat(ack(4, popTime)).isEqualTo(ResponseCode.MESSAGE_ILLEGAL);
        assertThat(offset()).isEqualTo(-1L);
        assertThat(lease()).isNotNull();
    }

    @Test
    public void oldAckAfterNewPopKeepsNewLease() {
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        assertThat(orderInfoManager.getTable()).isEmpty();

        long newPopTime = popTime + 10;
        pop(newPopTime, Arrays.asList(1L));
        // Duplicate ack of the reclaimed batch arrives after the new pop: no effect on the new lease.
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);
        QueueLevelConsumerManager.OrderInfo newBatch = lease();
        assertThat(newBatch).isNotNull();
        assertThat(newBatch.getPopTime()).isEqualTo(newPopTime);
        assertThat(newBatch.getCommitOffsetBit()).isZero();

        assertThat(ack(1, newPopTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(2L);
        assertThat(orderInfoManager.getTable()).isEmpty();
    }

    @Test
    public void commitOffsetFailureKeepsBatchAndRetryReclaims() {
        brokerController.getBrokerConfig().setEnableNotifyAfterPopOrderLockRelease(true);
        // First commit succeeds, the completing commit fails, the retry succeeds.
        ConsumerOffsetManager failing = Mockito.spy(brokerController.getConsumerOffsetManager());
        Mockito.doCallRealMethod().doThrow(new RuntimeException("commit failed")).doCallRealMethod()
            .when(failing).commitOffset(anyString(), anyString(), anyString(), anyInt(), anyLong());
        doReturn(failing).when(brokerController).getConsumerOffsetManager();

        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L, 1L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(1L);

        // The completing ack fails on offset commit: no reclaim, the fully acknowledged batch stays.
        assertThatThrownBy(() -> ack(1, popTime)).isInstanceOf(RuntimeException.class);
        assertThat(offset()).isEqualTo(1L);
        QueueLevelConsumerManager.OrderInfo batch = lease();
        assertThat(batch).isNotNull();
        assertThat(batch.getCommitOffsetBit()).isEqualTo(3L);
        verify(liteEventDispatcher, never()).dispatch(GROUP, LMQ, 0, 2L, -1L);
        verify(liteEventDispatcher, timeout(5_000)).dispatch(GROUP, LMQ, 0, -1L, -1L);

        // Retrying the same ack commits normally and then reclaims the batch.
        assertThat(ack(1, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(offset()).isEqualTo(2L);
        assertThat(orderInfoManager.getTable()).isEmpty();
        verify(liteEventDispatcher).dispatch(GROUP, LMQ, 0, 2L, -1L);
    }

    @Test
    public void staleRenewAfterReclaimDoesNotRecreateLeaseOrTouchNewBatch() throws Exception {
        brokerController.getBrokerConfig().setEnableNotifyAfterPopOrderLockRelease(true);
        long popTime = System.currentTimeMillis();
        pop(popTime, Arrays.asList(0L));
        assertThat(ack(0, popTime)).isEqualTo(ResponseCode.SUCCESS);
        assertThat(orderInfoManager.getTable()).isEmpty();

        // Renew with the reclaimed batch's handle: no lease is recreated.
        orderInfoManager.updateNextVisibleTime(LMQ, GROUP, 0, 0L, popTime, System.currentTimeMillis() + 30_000);
        assertThat(orderInfoManager.getTable()).isEmpty();

        // A new batch is installed; the stale renew must not modify it nor its pending notify.
        long newPopTime = popTime + 10;
        pop(newPopTime, Arrays.asList(1L));
        Map<?, ?> timeoutMap = timeoutMap();
        assertThat(timeoutMap).hasSize(1);
        Object newBatchTask = timeoutMap.values().iterator().next();

        orderInfoManager.updateNextVisibleTime(LMQ, GROUP, 0, 0L, popTime, System.currentTimeMillis() + 30_000);
        QueueLevelConsumerManager.OrderInfo newBatch = lease();
        assertThat(newBatch).isNotNull();
        assertThat(newBatch.getPopTime()).isEqualTo(newPopTime);
        assertThat(newBatch.getOffsetNextVisibleTime()).isNull();
        assertThat(timeoutMap).hasSize(1);
        assertThat(timeoutMap.values().iterator().next()).isSameAs(newBatchTask);
    }

    private Map<?, ?> timeoutMap() throws Exception {
        Field lockManagerField = QueueLevelConsumerManager.class.getDeclaredField("queueLevelConsumerOrderInfoLockManager");
        lockManagerField.setAccessible(true);
        Object lockManager = lockManagerField.get(orderInfoManager);
        Method getTimeoutMap = lockManager.getClass().getDeclaredMethod("getTimeoutMap");
        getTimeoutMap.setAccessible(true);
        return (Map<?, ?>) getTimeoutMap.invoke(lockManager);
    }
}