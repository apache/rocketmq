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

package org.apache.rocketmq.broker.offset;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.pop.orderly.QueueLevelConsumerManager;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

/**
 * Memory-based Consumer Order Information Manager for Lite Topics
 * Trade-off considerations::
 * 1. Lite Topics are primarily used for lightweight consumption where
 *    strict ordering requirements are relatively low
 * 2. Considering compatibility with traditional PushConsumer,
 *    a certain degree of ordering control failure is acceptable
 * 3. Avoiding I/O overhead from persistence operations
 * <p>
 * We may make structural adjustments and optimizations to reduce overhead and memory footprint.
 */
public class MemoryConsumerOrderInfoManager extends QueueLevelConsumerManager {

    public MemoryConsumerOrderInfoManager(BrokerController brokerController) {
        super(brokerController);
    }

    @Override
    protected void updateLockFreeTimestamp(String topic, String group, int queueId, OrderInfo orderInfo) {
        if (this.getConsumerOrderInfoLockManager() != null) {
            // use max lock free time to prevent unexpected blocking
            this.getConsumerOrderInfoLockManager().updateLockFreeTimestamp(
                topic, group, queueId, orderInfo.getMaxLockFreeTimestamp());
        }
    }

    public void suspendQueue(String topic, String group, int queueId, long popTime, long visibilityTimeout) {
        ConcurrentHashMap<Integer, OrderInfo> orderInfoMap = this.getTable().get(buildKey(topic, group));
        if (null == orderInfoMap) {
            return;
        }
        OrderInfo orderInfo = orderInfoMap.get(queueId);
        if (null == orderInfo) {
            return;
        }
        if (popTime != orderInfo.getPopTime()) {
            log.warn("suspendQueue, popTime not match. {}, {}, {}, popTime:{}", topic, group, orderInfo, popTime);
            return;
        }

        if (orderInfo.getOffsetConsumedCount() != null) {
            orderInfo.getOffsetConsumedCount().replaceAll((key, value) -> value > 0 ? value - 1 : value);
        }
        orderInfo.setOffsetNextVisibleTime(null);
        orderInfo.setInvisibleTime(visibilityTimeout - orderInfo.getPopTime());
        updateLockFreeTimestamp(topic, group, queueId, orderInfo);
    }

    public boolean isPopTimeMatched(String topic, String group, int queueId, long popTime) {
        ConcurrentHashMap<Integer, OrderInfo> queues = getTable().get(buildKey(topic, group));
        OrderInfo orderInfo = queues == null ? null : queues.get(queueId);
        return orderInfo != null && popTime > 0 && popTime == orderInfo.getPopTime();
    }

    /**
     * Release the unacked lease of an attempt whose response was lost, without committing offset. The negative pop
     * time invalidates its receipt handles: a renewal gets NO_MESSAGE, an ack gets success without committing offset.
     */
    public boolean releaseQueue(String topic, String group, int queueId, String attemptId) {
        ConcurrentHashMap<Integer, OrderInfo> orderInfoMap = this.getTable().get(buildKey(topic, group));
        OrderInfo orderInfo = orderInfoMap == null ? null : orderInfoMap.get(queueId);
        if (null == orderInfo || null == orderInfo.getOffsetList()
            || !Objects.equals(attemptId, orderInfo.getAttemptId()) || orderInfo.getPopTime() <= 0
            || IntStream.range(0, orderInfo.getOffsetList().size()).noneMatch(orderInfo::isNotAck)) {
            return false;
        }
        orderInfo.setPopTime(-orderInfo.getPopTime());
        orderInfo.setInvisibleTime(1L);
        orderInfo.setOffsetNextVisibleTime(null);
        updateLockFreeTimestamp(topic, group, queueId, orderInfo);
        return true;
    }

    /**
     * Remove the lease of a fully acknowledged batch, only if the queue still holds the batch popped
     * at the given popTime. When the inner map becomes empty, the outer topic@group entry is removed
     * on the same key, so a concurrent update() can never install a new batch into a detached map.
     *
     * @return true if the completed batch was removed
     */
    public boolean removeIfAllAck(String topic, String group, int queueId, long popTime) {
        boolean[] removed = new boolean[1];
        getTable().computeIfPresent(buildKey(topic, group), (key, qs) -> {
            OrderInfo current = qs.get(queueId);
            if (current != null && current.getPopTime() == popTime && isAllAck(current)) {
                qs.remove(queueId);
                removed[0] = true;
            }
            return qs.isEmpty() ? null : qs;
        });
        return removed[0];
    }

    /**
     * Whether every valid slot of this batch has been acknowledged. Having only the last slot
     * acknowledged does not mean the whole batch is complete. A batch larger than the bit width
     * cannot be judged by the mask, so it is never treated as complete.
     */
    private static boolean isAllAck(OrderInfo orderInfo) {
        List<Long> offsetList = orderInfo.getOffsetList();
        if (offsetList == null || offsetList.isEmpty() || offsetList.size() > Long.SIZE) {
            return false;
        }
        return orderInfo.getCommitOffsetBit() == (-1L >>> (Long.SIZE - offsetList.size()));
    }

    @Override
    public void persist() {
        // MemoryConsumerOrderInfoManager persist, do nothing.
    }
}
