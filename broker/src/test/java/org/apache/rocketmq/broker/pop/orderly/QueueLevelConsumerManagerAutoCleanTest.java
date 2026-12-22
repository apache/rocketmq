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
 * Container cleanup of the order table: an empty container is only dropped while it is still the
 * live one, so a batch installed concurrently survives.
 */
public class QueueLevelConsumerManagerAutoCleanTest {

    private static final String TOPIC = "%LMQ%$T#parent#0001$sthr_abc";
    private static final String GROUP = "G#group";
    private static final String KEY = TOPIC + "@" + GROUP;

    private static OrderInfo lease(QueueLevelConsumerManager manager, int queueId) {
        ConcurrentHashMap<Integer, OrderInfo> qs = manager.getTable().get(KEY);
        return qs == null ? null : qs.get(queueId);
    }

    private static OrderInfo pop(QueueLevelConsumerManager manager, long popTime) {
        manager.update("attempt-" + popTime, false, TOPIC, GROUP, 0, popTime, 60_000, Arrays.asList(0L),
            new StringBuilder());
        return lease(manager, 0);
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
    public void autoCleanKeepsContainerFilledAfterEmptyCheck() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager(brokerForCleanup());
        long popTime = System.currentTimeMillis();
        ConcurrentHashMap<Integer, OrderInfo> container = new ConcurrentHashMap<Integer, OrderInfo>() {
            @Override
            public boolean isEmpty() {
                boolean empty = super.isEmpty();
                if (empty) {
                    pop(manager, popTime);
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
}