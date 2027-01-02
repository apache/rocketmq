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

import java.util.Collections;
import java.util.Set;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.consumer.PullCallback;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.client.consumer.store.OffsetStore;
import org.apache.rocketmq.client.consumer.store.ReadOffsetType;
import org.apache.rocketmq.client.impl.CommunicationMode;
import org.apache.rocketmq.client.impl.factory.MQClientInstance;
import org.apache.rocketmq.common.ServiceState;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.Silent.class)
public class AssignedMessageQueueTest {
    private static final String GROUP = "AssignedMessageQueueTestGroup";
    private static final String TOPIC = "AssignedMessageQueueTestTopic";
    private static final String CLIENT_ID = "AssignedMessageQueueTestClient";

    private final MessageQueue messageQueue = new MessageQueue(TOPIC, "BrokerA", 0);

    @Mock
    private MQClientInstance clientInstance;
    @Mock
    private OffsetStore offsetStore;
    @Mock
    private PullAPIWrapper pullAPIWrapper;

    private DefaultLitePullConsumerImpl consumer;
    private RebalanceImpl rebalanceImpl;

    @Before
    public void init() throws Exception {
        when(clientInstance.getClientId()).thenReturn(CLIENT_ID);
        when(clientInstance.findConsumerIdList(anyString(), anyString())).thenReturn(Collections.singletonList(CLIENT_ID));
        when(offsetStore.readOffset(any(MessageQueue.class), any(ReadOffsetType.class))).thenReturn(0L);
        when(pullAPIWrapper.pullKernelImpl(any(MessageQueue.class), anyString(), anyString(), anyLong(), anyLong(),
            anyInt(), anyInt(), anyLong(), anyLong(), anyLong(), eq(CommunicationMode.SYNC), nullable(PullCallback.class)))
            .thenAnswer(invocation -> {
                long offset = invocation.getArgument(4);
                MessageExt message = new MessageExt();
                message.setTopic(TOPIC);
                message.setQueueOffset(offset);
                return new PullResult(PullStatus.FOUND, offset + 1, 0, offset + 1, Collections.singletonList(message));
            });

        // Start the consumer without a name server: only the parts that assign queues and pull are needed.
        DefaultLitePullConsumer litePullConsumer = new DefaultLitePullConsumer(GROUP);
        litePullConsumer.setPullThresholdForQueue(1);
        consumer = new DefaultLitePullConsumerImpl(litePullConsumer, null);
        FieldUtils.writeDeclaredField(consumer, "mQClientFactory", clientInstance, true);
        FieldUtils.writeDeclaredField(consumer, "offsetStore", offsetStore, true);
        FieldUtils.writeDeclaredField(consumer, "pullAPIWrapper", pullAPIWrapper, true);
        MethodUtils.invokeMethod(consumer, true, "initScheduledThreadPoolExecutor");
        MethodUtils.invokeMethod(consumer, true, "initRebalanceImpl");
        rebalanceImpl = (RebalanceImpl) FieldUtils.readDeclaredField(consumer, "rebalanceImpl", true);
        FieldUtils.writeDeclaredField(consumer, "serviceState", ServiceState.RUNNING, true);

        consumer.subscribe(TOPIC, "*");
        rebalance(Collections.singleton(messageQueue));
        assertThat(consumer.poll(5000)).isNotEmpty();
    }

    @After
    public void destroy() throws Exception {
        consumer.shutdown();
    }

    @Test
    public void testSubscribeAgainAfterUnsubscribe() throws Exception {
        ProcessQueue processQueue = rebalanceImpl.getProcessQueueTable().get(messageQueue);

        consumer.unsubscribe(TOPIC);
        assertThat(consumer.assignment()).isEmpty();

        consumer.subscribe(TOPIC, "*");
        rebalance(Collections.singleton(messageQueue));
        assertThat(consumer.assignment()).containsExactly(messageQueue);
        assertThat(consumer.poll(5000)).isNotEmpty();

        // The queue starts over, and the offset consumed before is kept.
        assertThat(processQueue.isDropped()).isTrue();
        assertThat(rebalanceImpl.getProcessQueueTable().get(messageQueue)).isNotSameAs(processQueue);
        verify(offsetStore).persist(messageQueue);
    }

    @Test
    public void testTopicReadableAgain() throws Exception {
        // The route of a topic without read permission has no queues to consume from.
        rebalance(Collections.emptySet());
        assertThat(consumer.assignment()).isEmpty();

        rebalance(Collections.singleton(messageQueue));
        assertThat(consumer.assignment()).containsExactly(messageQueue);
        assertThat(consumer.poll(5000)).isNotEmpty();
    }

    @Test
    public void testRebalanceKeepsAssignedQueue() throws Exception {
        ProcessQueue processQueue = rebalanceImpl.getProcessQueueTable().get(messageQueue);

        rebalance(Collections.singleton(messageQueue));
        assertThat(rebalanceImpl.getProcessQueueTable().get(messageQueue)).isSameAs(processQueue);
        assertThat(processQueue.isDropped()).isFalse();
        assertThat(consumer.poll(5000)).isNotEmpty();
    }

    private void rebalance(Set<MessageQueue> messageQueues) {
        consumer.updateTopicSubscribeInfo(TOPIC, messageQueues);
        consumer.doRebalance();
    }
}
