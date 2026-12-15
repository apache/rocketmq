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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.remoting.netty.NettyRequestProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.header.PopMessageRequestHeader;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies the long-polling "resonance" (phase concentration) of idle Pop requests and that
 * {@code popPollingTimeoutJitterMillis} (A2: random early timeout) disperses it.
 *
 * <p>The closed loop is simulated faithfully: the 20ms scan wakes expired requests, the processor
 * re-runs (reads empty) and the client immediately re-sends with zero jitter. A common-init event
 * (S1: notifyMasterOnline / rebalance) wakes the whole population at once; without jitter the grid
 * keeps it locked into one tick (concentration rises and persists), with jitter it disperses.
 */
public class PopLongPollingJitterTest {

    private static final String TOPIC = "resonanceTopic";
    private static final String GROUP = "resonanceGroup";
    private static final int QUEUE_ID = -1;
    private static final long POLL_TIME = 200;
    private static final long JITTER = 100;
    private static final int CLIENTS = 240;
    private static final long DURATION = 5000;
    private static final long TICK = 20;

    private BrokerConfig brokerConfig;
    private ThreadPoolExecutor executor;
    private PopLongPollingService service;
    private ChannelHandlerContext ctx;
    private RemotingCommand command;

    private final List<Long> wakeTimes = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void setUp() throws Exception {
        brokerConfig = new BrokerConfig();
        brokerConfig.setPopPollingMapSize(1000);
        brokerConfig.setPopPollingSize(10000);
        brokerConfig.setMaxPopPollingSize(100000);

        BrokerController brokerController = mock(BrokerController.class);
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        executor = new ThreadPoolExecutor(16, 16, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        when(brokerController.getPullMessageExecutor()).thenReturn(executor);

        ctx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        when(ctx.channel()).thenReturn(channel);
        when(channel.isActive()).thenReturn(true);
        command = mock(RemotingCommand.class);

        // Re-run reads empty -> client immediately re-sends (zero-jitter), re-registering at born=now.
        NettyRequestProcessor processor = (c, cmd) -> {
            wakeTimes.add(System.currentTimeMillis());
            service.polling(c, cmd, header(System.currentTimeMillis()), null, null);
            return null;
        };
        service = new PopLongPollingService(brokerController, processor, false);
        // Skip the periodic cleanUnusedResource (needs TopicConfigManager) during the short test.
        FieldUtils.writeDeclaredField(service, "lastCleanTime", System.currentTimeMillis(), true);
    }

    @After
    public void tearDown() {
        service.shutdown();
        executor.shutdownNow();
    }

    private PollingHeader header(long bornTime) {
        PopMessageRequestHeader h = new PopMessageRequestHeader();
        h.setTopic(TOPIC);
        h.setConsumerGroup(GROUP);
        h.setQueueId(QUEUE_ID);
        h.setBornTime(bornTime);
        h.setPollTime(POLL_TIME);
        return new PollingHeader(h);
    }

    private void register(long bornTime) {
        service.polling(ctx, command, header(bornTime), null, null);
    }

    private ConcurrentSkipListSet<PopRequest> pending() {
        return service.getPollingMap().getIfPresent(KeyBuilder.buildPollingKey(TOPIC, GROUP, QUEUE_ID));
    }

    @Test
    public void expiredDeterministicWhenJitterOffTest() {
        brokerConfig.setPopPollingTimeoutJitterMillis(0);
        long born = System.currentTimeMillis();
        for (int i = 0; i < 50; i++) {
            register(born);
        }
        for (PopRequest request : pending()) {
            assertEquals(born + POLL_TIME, request.getExpired());
        }
    }

    @Test
    public void expiredRandomizedWhenJitterOnTest() {
        brokerConfig.setPopPollingTimeoutJitterMillis(JITTER);
        long born = System.currentTimeMillis();
        for (int i = 0; i < 200; i++) {
            register(born);
        }
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        Set<Long> distinct = new HashSet<>();
        for (PopRequest request : pending()) {
            long expired = request.getExpired();
            min = Math.min(min, expired);
            max = Math.max(max, expired);
            distinct.add(expired);
        }
        assertTrue("expired must not exceed born+pollTime", max <= born + POLL_TIME);
        assertTrue("expired must not advance more than jitter", min >= born + POLL_TIME - JITTER);
        assertTrue("expired should spread across the jitter window", max - min > JITTER / 2);
        assertTrue("expired should take many distinct values", distinct.size() > 50);
    }

    @Test
    public void phaseConcentratesWithoutJitterTest() throws Exception {
        double[] ratio = runPhaseDynamics(0);
        assertTrue("idle requests should concentrate over time without jitter, late=" + ratio[1],
            ratio[1] > 3.0);
        assertTrue("concentration should rise after common-init, early=" + ratio[0] + ", late=" + ratio[1],
            ratio[1] > ratio[0] * 1.3);
    }

    @Test
    public void jitterDispersesPhaseTest() throws Exception {
        double[] ratio = runPhaseDynamics(JITTER);
        assertTrue("jitter should keep requests dispersed, late=" + ratio[1], ratio[1] < 2.5);
    }

    /**
     * Starts with a population spread over one period, lets the loop run, then fires a common-init
     * merge (wakes everyone at once). Returns {early peak/mean ratio, late peak/mean ratio}.
     */
    private double[] runPhaseDynamics(long jitterMillis) throws Exception {
        brokerConfig.setPopPollingTimeoutJitterMillis(jitterMillis);
        long base = System.currentTimeMillis();
        for (int i = 0; i < CLIENTS; i++) {
            register(base - POLL_TIME + i * POLL_TIME / CLIENTS);
        }
        service.start();
        long start = System.currentTimeMillis();
        boolean merged = false;
        while (System.currentTimeMillis() - start < DURATION) {
            if (!merged && System.currentTimeMillis() - start >= 600) {
                mergeAll();
                merged = true;
            }
            Thread.sleep(20);
        }
        double early = peakToMeanRatio(start + 200, start + 600);
        double late = peakToMeanRatio(start + 2500, start + DURATION);
        return new double[] {early, late};
    }

    private void mergeAll() {
        for (int i = 0; i < CLIENTS * 2; i++) {
            if (!service.notifyMessageArriving(TOPIC, QUEUE_ID, GROUP, null, 0L, null, null)) {
                break;
            }
        }
    }

    /**
     * Peak-to-mean ratio of wake counts binned by the 20ms scan tick. A phase-locked population
     * bursts into one tick per cycle (ratio ~ cycle/tick), a dispersed population is flat (ratio ~ 1).
     */
    private double peakToMeanRatio(long from, long to) {
        Map<Long, Integer> bins = new HashMap<>();
        int total = 0;
        synchronized (wakeTimes) {
            for (long t : wakeTimes) {
                if (t >= from && t < to) {
                    bins.merge(t / TICK, 1, Integer::sum);
                    total++;
                }
            }
        }
        int numBins = (int) ((to - from) / TICK);
        if (total == 0 || numBins == 0) {
            return 0;
        }
        int peak = 0;
        for (int count : bins.values()) {
            peak = Math.max(peak, count);
        }
        return peak / ((double) total / numBins);
    }
}