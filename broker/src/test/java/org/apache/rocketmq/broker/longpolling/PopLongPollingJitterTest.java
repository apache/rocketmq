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

import io.netty.channel.ChannelHandlerContext;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.remoting.netty.NettyRequestProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.header.PopMessageRequestHeader;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

/**
 * Verifies the idle-timeout jitter (A2) expiry computation in {@link PopLongPollingService#polling}.
 * With jitter disabled the expiry is deterministic (bornTime + pollTime); with jitter enabled it is
 * advanced by a random offset bounded by min(jitter, pollTime/2), which breaks the phase locking that
 * concentrates idle long-polling requests into periodic bursts.
 */
@RunWith(MockitoJUnitRunner.class)
public class PopLongPollingJitterTest {

    private static final String TOPIC = "jitterTopic";
    private static final String GROUP = "jitterGroup";
    private static final int QUEUE_ID = -1;
    private static final long POLL_TIME = 200;
    private static final long JITTER = 100;

    @Mock
    private BrokerController brokerController;
    @Mock
    private NettyRequestProcessor processor;
    @Mock
    private ChannelHandlerContext ctx;
    @Mock
    private RemotingCommand command;

    private BrokerConfig brokerConfig;
    private PopLongPollingService service;

    @Before
    public void setUp() {
        brokerConfig = new BrokerConfig();
        brokerConfig.setPopPollingMapSize(1000);
        brokerConfig.setPopPollingSize(10000);
        brokerConfig.setMaxPopPollingSize(100000);
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        service = new PopLongPollingService(brokerController, processor, false);
    }

    private void register(long bornTime) {
        PopMessageRequestHeader h = new PopMessageRequestHeader();
        h.setTopic(TOPIC);
        h.setConsumerGroup(GROUP);
        h.setQueueId(QUEUE_ID);
        h.setBornTime(bornTime);
        h.setPollTime(POLL_TIME);
        service.polling(ctx, command, new PollingHeader(h), null, null);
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
}