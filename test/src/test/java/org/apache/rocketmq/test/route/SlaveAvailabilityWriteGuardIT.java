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
package org.apache.rocketmq.test.route;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MQVersion;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.PermName;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.namesrv.NamesrvConfig;
import org.apache.rocketmq.namesrv.NamesrvController;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.route.TopicRouteData;
import org.apache.rocketmq.store.config.BrokerRole;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.ha.DefaultHAService;
import org.apache.rocketmq.store.ha.HAConnection;
import org.apache.rocketmq.store.ha.HAConnectionState;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SlaveAvailabilityWriteGuardIT {
    @Rule
    public TemporaryFolder data = new TemporaryFolder();

    private final String previousVersion = System.getProperty(RemotingCommand.REMOTING_VERSION_KEY);
    private final String topic = "Guard_" + UUID.randomUUID();
    private final List<BrokerController> brokers = new ArrayList<>();
    private final DefaultMQProducer producer = new DefaultMQProducer("Producer_" + topic);
    private final DefaultMQPullConsumer consumer = new DefaultMQPullConsumer("Consumer_" + topic);
    private NamesrvController namesrv;
    private String address;

    @Test
    public void protectProducerWritesWithoutRemovingReadRoutes() throws Exception {
        System.setProperty(RemotingCommand.REMOTING_VERSION_KEY, Integer.toString(MQVersion.CURRENT_VERSION));
        NamesrvConfig namesrvConfig = new NamesrvConfig();
        namesrvConfig.setKvConfigPath(data.getRoot() + "/kvConfig.json");
        namesrvConfig.setConfigStorePath(data.getRoot() + "/namesrv.properties");
        NettyServerConfig server = new NettyServerConfig();
        server.setListenPort(0);
        namesrv = new NamesrvController(namesrvConfig, server);
        assertTrue(namesrv.initialize());
        namesrv.start();
        address = "127.0.0.1:" + namesrv.getNettyServerConfig().getListenPort();
        BrokerController masterA = startBroker("guard-a", BrokerRole.SYNC_MASTER, null);
        startBroker("guard-b", BrokerRole.SYNC_MASTER, null);
        await().atMost(30, SECONDS).until(() -> hasRoute("guard-a", false) && hasRoute("guard-b", false));

        // Exercise both a pinned HA address and discovery through the read-only master route.
        BrokerController slaveA = startBroker("guard-a", BrokerRole.SLAVE, masterA.getHAServerAddr());
        assertEquals(masterA.getHAServerAddr(), slaveA.getMessageStore().getHaService().getHAClient().getHaMasterAddress());
        startBroker("guard-b", BrokerRole.SLAVE, null);
        await().atMost(30, SECONDS).until(() -> hasRoute("guard-a", true) && hasRoute("guard-b", true));

        producer.setNamesrvAddr(address);
        producer.setInstanceName(topic);
        producer.setRetryTimesWhenSendFailed(0);
        producer.start();
        consumer.setNamesrvAddr(address);
        consumer.setInstanceName(topic);
        consumer.start();
        MessageQueue queueA = new MessageQueue(topic, "guard-a", 0);
        byte[] body = "before-disconnect".getBytes(StandardCharsets.UTF_8);
        assertEquals(SendStatus.SEND_OK, producer.send(new Message(topic, body), queueA).getSendStatus());

        // Fail just the HA link. NameServer still sees both brokers as alive.
        slaveA.getMessageStore().updateHaMasterAddress(null);
        HAConnection connection = ((DefaultHAService) masterA.getMessageStore().getHaService()).getSingleTransferConnection();
        connection.close();
        assertRejected(queueA);
        await().atMost(10, SECONDS).until(() -> connection.getCurrentState() == HAConnectionState.SHUTDOWN);
        assertTrue(hasRoute("guard-a", true));
        await().atMost(30, SECONDS).until(() -> hasRoute("guard-a", false));
        assertRejected(queueA);

        producer.getDefaultMQProducerImpl().getMqClientFactory().updateTopicRouteInfoFromNameServer(topic);
        assertEquals(1, producer.fetchPublishMessageQueues(topic).size());
        SendResult routed = producer.send(new Message(topic, body));
        assertEquals(SendStatus.SEND_OK, routed.getSendStatus());
        assertEquals("guard-b", routed.getMessageQueue().getBrokerName());
        assertTrue(consumer.fetchSubscribeMessageQueues(topic).contains(queueA));
        PullResult result = consumer.pull(queueA, "*", 0, 10);
        assertEquals(PullStatus.FOUND, result.getPullStatus());
        assertEquals(1, result.getMsgFoundList().size());
        assertArrayEquals(body, result.getMsgFoundList().get(0).getBody());

        slaveA.getMessageStore().updateHaMasterAddress(masterA.getHAServerAddr());
        await().atMost(30, SECONDS).until(() -> hasRoute("guard-a", true));
        assertEquals(2, producer.fetchPublishMessageQueues(topic).size());
        SendResult recovered = producer.send(new Message(topic, body), queueA);
        assertEquals(SendStatus.SEND_OK, recovered.getSendStatus());
        assertEquals(1L, recovered.getQueueOffset());
    }

    private void assertRejected(MessageQueue queue) throws Exception {
        try {
            producer.send(new Message(topic, new byte[] {1}), queue);
            fail("A pinned send must not bypass producer protection");
        } catch (MQBrokerException e) {
            assertEquals(ResponseCode.SERVICE_NOT_AVAILABLE, e.getResponseCode());
        }
    }

    private boolean hasRoute(String broker, boolean writable) {
        TopicRouteData route = namesrv.getRouteInfoManager().pickupTopicRouteData(topic);
        return route != null && route.getQueueDatas().stream().anyMatch(q -> broker.equals(q.getBrokerName())
            && PermName.isReadable(q.getPerm()) && PermName.isWriteable(q.getPerm()) == writable);
    }

    private BrokerController startBroker(String name, BrokerRole role, String masterHaAddress) throws Exception {
        boolean master = role == BrokerRole.SYNC_MASTER;
        BrokerConfig config = new BrokerConfig();
        config.setBrokerName(name);
        config.setBrokerIP1("127.0.0.1");
        config.setBrokerIP2("127.0.0.1");
        config.setNamesrvAddr(address);
        config.setBrokerId(master ? 0 : 1);
        config.setAutoDisableWriteWhenSlaveOffline(master);
        config.setForceRegister(false);
        MessageStoreConfig store = new MessageStoreConfig();
        store.setStorePathRootDir(data.newFolder().getAbsolutePath());
        store.setHaListenPort(0);
        store.setMappedFileSizeCommitLog(10 * 1024 * 1024);
        store.setMaxIndexNum(1000);
        store.setMaxHashSlotNum(4000);
        store.setTimerWheelEnable(false);
        store.setBrokerRole(role);
        store.setTotalReplicas(2);
        store.setInSyncReplicas(2);
        store.setHaSendHeartbeatInterval(500);
        store.setHaMasterAddress(masterHaAddress);
        NettyServerConfig server = new NettyServerConfig();
        server.setListenPort(0);
        BrokerController broker = new BrokerController(config, server, new NettyClientConfig(), store);
        assertTrue(broker.initialize());
        brokers.add(broker);
        broker.start();
        if (master) {
            broker.getTopicConfigManager().updateTopicConfig(new TopicConfig(topic, 1, 1, 6));
            broker.registerBrokerAll(false, false, true);
        }
        return broker;
    }

    @After
    public void shutdownCluster() {
        producer.shutdown();
        consumer.shutdown();
        for (int i = brokers.size() - 1; i >= 0; i--) {
            BrokerController broker = brokers.get(i);
            broker.shutdown();
            broker.getMessageStore().destroy();
        }
        if (namesrv != null) {
            namesrv.shutdown();
        }
        if (previousVersion == null) {
            System.clearProperty(RemotingCommand.REMOTING_VERSION_KEY);
        } else {
            System.setProperty(RemotingCommand.REMOTING_VERSION_KEY, previousVersion);
        }
    }
}
