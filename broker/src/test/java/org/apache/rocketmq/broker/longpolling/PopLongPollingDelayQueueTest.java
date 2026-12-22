/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.rocketmq.broker.longpolling;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.subscription.SubscriptionGroupManager;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.remoting.netty.NettyRequestProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.header.PopMessageRequestHeader;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies the event-driven expiration path (popPollingDelayQueueEnable): requests are dual-registered
 * into the per-key set and a global DelayQueue, the per-key set arbitrates wake-up ownership, and an
 * arrival wake lazily cancels the pending expiration. Also covers the PopRequest.COMPARATOR fix
 * required for set removal (self-compare must return 0, long deltas must not overflow int).
 */
@RunWith(MockitoJUnitRunner.class)
public class PopLongPollingDelayQueueTest {

    private static final String TOPIC = "delayQueueTopic";
    private static final String GROUP = "delayQueueGroup";
    private static final int QUEUE_ID = 0;

    @Mock
    private BrokerController brokerController;
    @Mock
    private NettyRequestProcessor processor;
    @Mock
    private ChannelHandlerContext ctx;
    @Mock
    private Channel channel;
    @Mock
    private ExecutorService pullMessageExecutor;
    @Mock
    private TopicConfigManager topicConfigManager;
    @Mock
    private SubscriptionGroupManager subscriptionGroupManager;

    private BrokerConfig brokerConfig;
    private PopLongPollingService service;
    private final List<RemotingCommand> wakeCommands = Collections.synchronizedList(new ArrayList<>());
    private final List<Long> wakeTimes = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void setUp() {
        brokerConfig = new BrokerConfig();
        brokerConfig.setPopPollingMapSize(1000);
        brokerConfig.setPopPollingSize(10000);
        brokerConfig.setMaxPopPollingSize(100000);
        brokerConfig.setPopPollingTimeoutJitterMillis(0);
        brokerConfig.setPopPollingDelayQueueEnable(true);
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        service = new PopLongPollingService(brokerController, processor, false);
    }

    @After
    public void tearDown() {
        service.shutdown(true);
    }

    private void stubWakeUpPath() throws Exception {
        when(channel.isActive()).thenReturn(true);
        when(ctx.channel()).thenReturn(channel);
        when(brokerController.getPullMessageExecutor()).thenReturn(pullMessageExecutor);
        when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);
        when(brokerController.getSubscriptionGroupManager()).thenReturn(subscriptionGroupManager);
        when(topicConfigManager.selectTopicConfig(anyString())).thenReturn(new TopicConfig(TOPIC));
        when(subscriptionGroupManager.containsSubscriptionGroup(anyString())).thenReturn(true);
        when(pullMessageExecutor.submit(any(Runnable.class))).thenAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        });
        when(processor.processRequest(any(), any())).thenAnswer(invocation -> {
            wakeCommands.add(invocation.getArgument(1));
            wakeTimes.add(System.currentTimeMillis());
            return null;
        });
    }

    private RemotingCommand register(long bornTime, long pollTime) {
        PopMessageRequestHeader h = new PopMessageRequestHeader();
        h.setTopic(TOPIC);
        h.setConsumerGroup(GROUP);
        h.setQueueId(QUEUE_ID);
        h.setBornTime(bornTime);
        h.setPollTime(pollTime);
        RemotingCommand command = mock(RemotingCommand.class);
        assertEquals(PollingResult.POLLING_SUC,
            service.polling(ctx, command, new PollingHeader(h), null, null));
        return command;
    }

    private ConcurrentSkipListSet<PopRequest> pending() {
        return service.getPollingMap().getIfPresent(KeyBuilder.buildPollingKey(TOPIC, GROUP, QUEUE_ID));
    }

    private DelayQueue<?> expirationQueue() throws IllegalAccessException {
        return (DelayQueue<?>) FieldUtils.readDeclaredField(service, "expirationQueue", true);
    }

    private long totalPollingNum() throws IllegalAccessException {
        return ((AtomicLong) FieldUtils.readDeclaredField(service, "totalPollingNum", true)).get();
    }

    private void awaitWakes(int expected, long timeoutMillis) throws InterruptedException {
        long end = System.currentTimeMillis() + timeoutMillis;
        while (wakeCommands.size() < expected && System.currentTimeMillis() < end) {
            Thread.sleep(10);
        }
        assertEquals(expected, wakeCommands.size());
    }

    @Test
    public void comparatorTest() {
        ConcurrentSkipListSet<PopRequest> set = new ConcurrentSkipListSet<>(PopRequest.COMPARATOR);
        PopRequest request = new PopRequest(mock(RemotingCommand.class), ctx,
            System.currentTimeMillis() + 1000, null, null);
        set.add(request);
        assertTrue("set must locate the request itself for removal", set.remove(request));
        assertTrue(set.isEmpty());
        PopRequest early = new PopRequest(mock(RemotingCommand.class), ctx, 0, null, null);
        PopRequest late = new PopRequest(mock(RemotingCommand.class), ctx, 3_000_000_000L, null, null);
        assertTrue("expired delta beyond int range must not overflow",
            PopRequest.COMPARATOR.compare(early, late) < 0);
        assertTrue(PopRequest.COMPARATOR.compare(late, early) > 0);
    }

    @Test
    public void pollingDualRegistrationTest() throws IllegalAccessException {
        register(System.currentTimeMillis(), 1000);
        assertEquals(1, pending().size());
        assertEquals(1, expirationQueue().size());
        assertEquals(1, totalPollingNum());
        // Disabled: request stays in the per-key set but is not registered for delay-queue expiration.
        brokerConfig.setPopPollingDelayQueueEnable(false);
        service = new PopLongPollingService(brokerController, processor, false);
        register(System.currentTimeMillis(), 1000);
        assertEquals(1, pending().size());
        assertEquals(0, expirationQueue().size());
    }

    @Test
    public void expireReleasesAtDeadlineTest() throws Exception {
        stubWakeUpPath();
        long base = System.currentTimeMillis();
        long pollTime = 1000;
        int count = 8;
        List<RemotingCommand> commands = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            commands.add(register(base + i * 5L, pollTime));
        }
        service.start();
        awaitWakes(count, 3000);
        assertEquals("wake order must follow deadline order", commands, wakeCommands);
        long firstDeadline = base + pollTime - 50;
        long firstWake = wakeTimes.get(0);
        assertTrue("released too early: " + (firstWake - firstDeadline), firstWake >= firstDeadline - 10);
        assertTrue("released too late: " + (firstWake - firstDeadline), firstWake <= firstDeadline + 200);
        long span = wakeTimes.get(count - 1) - wakeTimes.get(0);
        assertTrue("5ms-staggered deadlines must not collapse into one scan tick, span=" + span,
            span >= 25);
        assertTrue("expired requests must be removed from their key set", pending().isEmpty());
        assertEquals(0, totalPollingNum());
        assertEquals(0, expirationQueue().size());
    }

    @Test
    public void arrivalWakeCancelsExpirationTest() throws Exception {
        stubWakeUpPath();
        long born = System.currentTimeMillis();
        RemotingCommand command = register(born, 2000);
        service.start();
        assertTrue(service.notifyMessageArriving(TOPIC, QUEUE_ID, GROUP, null, 0, null, null));
        awaitWakes(1, 1000);
        assertEquals(command, wakeCommands.get(0));
        assertTrue(pending().isEmpty());
        assertEquals(0, totalPollingNum());
        // The stale expiration entry surfaces after its deadline and must be skipped silently.
        Thread.sleep(2100);
        assertEquals("arrival-woken request must not be woken again by expiration", 1, wakeCommands.size());
        assertEquals(0, expirationQueue().size());
    }

    @Test
    public void shutdownDrainsPendingTest() throws Exception {
        stubWakeUpPath();
        RemotingCommand command = register(System.currentTimeMillis(), 5000);
        service.start();
        service.shutdown();
        awaitWakes(1, 3000);
        assertEquals(command, wakeCommands.get(0));
        assertTrue(pending().isEmpty());
        assertEquals(0, expirationQueue().size());
    }
}