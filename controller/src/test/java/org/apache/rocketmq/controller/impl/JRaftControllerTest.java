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
package org.apache.rocketmq.controller.impl;

import java.io.File;
import java.net.ServerSocket;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.rocketmq.common.ControllerConfig;
import org.apache.rocketmq.controller.impl.heartbeat.BrokerIdentityInfo;
import org.apache.rocketmq.controller.impl.heartbeat.BrokerLiveInfo;
import org.apache.rocketmq.controller.impl.task.RaftBrokerHeartBeatEventRequest;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.controller.ElectMasterRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.controller.register.ApplyBrokerIdRequestHeader;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

public class JRaftControllerTest {
    private static final String CLUSTER_NAME = "cluster-a";
    private static final String BROKER_NAME = "broker-a";

    private JRaftController controller;
    private String storePath;

    @Before
    public void startSingleNodeController() throws Exception {
        storePath = System.getProperty("java.io.tmpdir") + File.separator + "jraft-controller-test-" + UUID.randomUUID();
        final ControllerConfig config = new ControllerConfig();
        config.setControllerStorePath(storePath);
        config.getJraftConfig().setjRaftServerId("localhost:" + freePort());
        config.getJraftConfig().setjRaftInitConf(config.getJraftConfig().getjRaftServerId());
        config.getJraftConfig().setjRaftControllerRPCAddr("localhost:" + freePort());
        controller = new JRaftController(config, null);
        controller.startup();
        await().atMost(10, TimeUnit.SECONDS).until(() -> controller.isLeaderState());
    }

    @After
    public void shutdown() throws Exception {
        if (controller != null) {
            controller.shutdown();
        }
        FileUtils.deleteQuietly(new File(storePath));
    }

    @Test
    public void testBrokerLivenessShouldNotDependOnRequesterClock() throws Exception {
        apply(1L);
        apply(2L);
        final long now = System.currentTimeMillis();
        heartbeat(1L, now);
        heartbeat(2L, now);
        assertEquals(ResponseCode.SUCCESS, elect(ElectMasterRequestHeader.ofBrokerTrigger(CLUSTER_NAME, BROKER_NAME, 1L)).getCode());

        // Both brokers have been silent for 10s while their heartbeat timeout is 1s: from the controller's
        // point of view they are dead, including the master.
        final long stale = now - 10_000L;
        heartbeat(1L, stale);
        heartbeat(2L, stale);

        // Broker 2 asks for an election, but its clock is 20s behind the controller.
        final ElectMasterRequestHeader request = ElectMasterRequestHeader.ofBrokerTrigger(CLUSTER_NAME, BROKER_NAME, 2L);
        request.setInvokeTime(System.currentTimeMillis() - 20_000L);
        final RemotingCommand response = elect(request);

        // The dead master must not be reported as still alive.
        assertEquals(ResponseCode.CONTROLLER_ELECT_MASTER_FAILED, response.getCode());
    }

    private void apply(long brokerId) throws Exception {
        final RemotingCommand response = controller.applyBrokerId(
            new ApplyBrokerIdRequestHeader(CLUSTER_NAME, BROKER_NAME, brokerId, "127.0.0.1:" + (10910 + brokerId) + ";" + brokerId))
            .get(10, TimeUnit.SECONDS);
        assertEquals(ResponseCode.SUCCESS, response.getCode());
    }

    private void heartbeat(long brokerId, long lastUpdateTimestamp) throws Exception {
        final BrokerLiveInfo liveInfo = new BrokerLiveInfo(BROKER_NAME, "127.0.0.1:" + (10910 + brokerId), brokerId,
            lastUpdateTimestamp, 1000L, null, 1, 0L, 0, 0L);
        final RemotingCommand response = controller.onBrokerHeartBeat(
            new RaftBrokerHeartBeatEventRequest(new BrokerIdentityInfo(CLUSTER_NAME, BROKER_NAME, brokerId), liveInfo))
            .get(10, TimeUnit.SECONDS);
        assertEquals(ResponseCode.SUCCESS, response.getCode());
    }

    private RemotingCommand elect(ElectMasterRequestHeader request) throws Exception {
        return controller.electMaster(request).get(10, TimeUnit.SECONDS);
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
