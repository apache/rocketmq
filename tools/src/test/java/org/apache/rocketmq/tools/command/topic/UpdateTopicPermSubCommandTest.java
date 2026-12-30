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
package org.apache.rocketmq.tools.command.topic;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.remoting.netty.NettyRemotingServer;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.ClusterInfo;
import org.apache.rocketmq.remoting.protocol.header.CreateTopicRequestHeader;
import org.apache.rocketmq.remoting.protocol.route.BrokerData;
import org.apache.rocketmq.remoting.protocol.route.QueueData;
import org.apache.rocketmq.remoting.protocol.route.TopicRouteData;
import org.apache.rocketmq.srvutil.ServerUtil;
import org.junit.After;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class UpdateTopicPermSubCommandTest {
    private final List<NettyRemotingServer> servers = new ArrayList<>();
    private final Map<String, CreateTopicRequestHeader> updates = new ConcurrentHashMap<>();
    private final TopicRouteData route = new TopicRouteData();
    private final ClusterInfo clusterInfo = new ClusterInfo();
    private final Map<String, BrokerData> brokerAddrTable = new HashMap<>();

    @After
    public void shutdownServers() {
        servers.forEach(NettyRemotingServer::shutdown);
    }

    @Test
    public void testExecute() {
        UpdateTopicPermSubCommand cmd = new UpdateTopicPermSubCommand();
        Options options = ServerUtil.buildCommandlineOptions(new Options());
        String[] subargs = new String[] {"-b 127.0.0.1:10911", "-c default-cluster", "-t unit-test", "-p 6"};
        final CommandLine commandLine =
            ServerUtil.parseCmdLine("mqadmin " + cmd.commandName(), subargs,
                cmd.buildCommandlineOptions(options), new DefaultParser());
        assertThat(commandLine.getOptionValue('b').trim()).isEqualTo("127.0.0.1:10911");
        assertThat(commandLine.getOptionValue('c').trim()).isEqualTo("default-cluster");
        assertThat(commandLine.getOptionValue('t').trim()).isEqualTo("unit-test");
        assertThat(commandLine.getOptionValue('p').trim()).isEqualTo("6");
    }

    @Test
    public void testBrokerKeepsItsOwnQueueNums() throws Exception {
        startBroker("broker-a", 4, 4, 6, 0);
        String brokerB = startBroker("broker-b", 16, 12, 6, 1);

        execute("-t", "unit-test", "-b", brokerB, "-p", "4");

        assertThat(updates).containsOnlyKeys("broker-b");
        assertUpdate("broker-b", 16, 12, 4, 1);
    }

    @Test
    public void testClusterKeepsQueueNumsOfEachBroker() throws Exception {
        startBroker("broker-a", 4, 4, 6, 0);
        startBroker("broker-b", 16, 12, 2, 1);
        startBroker("broker-c", 1, 2, 6, 2);

        execute("-t", "unit-test", "-c", "test-cluster", "-p", "4");

        assertThat(updates).containsOnlyKeys("broker-a", "broker-b", "broker-c");
        assertUpdate("broker-a", 4, 4, 4, 0);
        assertUpdate("broker-b", 16, 12, 4, 1);
        assertUpdate("broker-c", 1, 2, 4, 2);
    }

    @Test
    public void testClusterUsesFirstRouteEntryForMasterWithoutTopic() throws Exception {
        startBroker("broker-a", 4, 4, 6, 0);
        startBroker("broker-b", 16, 12, 6, 1);
        startBroker("broker-c", 1, 2, 6, 2);
        route.getQueueDatas().removeIf(data -> "broker-c".equals(data.getBrokerName()));
        route.getBrokerDatas().removeIf(data -> "broker-c".equals(data.getBrokerName()));

        execute("-t", "unit-test", "-c", "test-cluster", "-p", "4");

        assertThat(updates).containsOnlyKeys("broker-a", "broker-b", "broker-c");
        assertUpdate("broker-b", 16, 12, 4, 1);
        assertUpdate("broker-c", 4, 4, 4, 0);
    }

    private void assertUpdate(String brokerName, int readQueueNums, int writeQueueNums, int perm, int topicSysFlag) {
        CreateTopicRequestHeader header = updates.get(brokerName);
        assertThat(header.getReadQueueNums()).isEqualTo(readQueueNums);
        assertThat(header.getWriteQueueNums()).isEqualTo(writeQueueNums);
        assertThat(header.getPerm()).isEqualTo(perm);
        assertThat(header.getTopicSysFlag()).isEqualTo(topicSysFlag);
    }

    private void execute(String... args) throws Exception {
        clusterInfo.setBrokerAddrTable(brokerAddrTable);
        clusterInfo.setClusterAddrTable(new HashMap<>());
        clusterInfo.getClusterAddrTable().put("test-cluster", new HashSet<>(brokerAddrTable.keySet()));

        NettyRemotingServer nameServer = createServer();
        nameServer.registerProcessor(RequestCode.GET_ROUTEINFO_BY_TOPIC, (ctx, request) -> success(route.encode()), null);
        nameServer.registerProcessor(RequestCode.GET_BROKER_CLUSTER_INFO, (ctx, request) -> success(clusterInfo.encode()), null);

        UpdateTopicPermSubCommand cmd = new UpdateTopicPermSubCommand();
        Options options = cmd.buildCommandlineOptions(new Options());
        CommandLine commandLine = new DefaultParser().parse(options, args);
        String previousNamesrv = System.setProperty(MixAll.NAMESRV_ADDR_PROPERTY, start(nameServer));
        try {
            cmd.execute(commandLine, options, null);
        } finally {
            if (previousNamesrv == null) {
                System.clearProperty(MixAll.NAMESRV_ADDR_PROPERTY);
            } else {
                System.setProperty(MixAll.NAMESRV_ADDR_PROPERTY, previousNamesrv);
            }
        }
    }

    private String startBroker(String brokerName, int readQueueNums, int writeQueueNums, int perm, int topicSysFlag) {
        NettyRemotingServer broker = createServer();
        broker.registerProcessor(RequestCode.UPDATE_AND_CREATE_TOPIC, (ctx, request) -> {
            updates.put(brokerName, request.decodeCommandCustomHeader(CreateTopicRequestHeader.class));
            return success(null);
        }, null);
        String addr = start(broker);

        QueueData queueData = new QueueData();
        queueData.setBrokerName(brokerName);
        queueData.setReadQueueNums(readQueueNums);
        queueData.setWriteQueueNums(writeQueueNums);
        queueData.setPerm(perm);
        queueData.setTopicSysFlag(topicSysFlag);
        route.getQueueDatas().add(queueData);
        BrokerData brokerData = new BrokerData("test-cluster", brokerName,
            new HashMap<>(Collections.singletonMap(MixAll.MASTER_ID, addr)));
        route.getBrokerDatas().add(brokerData);
        brokerAddrTable.put(brokerName, brokerData);
        return addr;
    }

    private NettyRemotingServer createServer() {
        NettyServerConfig config = new NettyServerConfig();
        config.setBindAddress("127.0.0.1");
        config.setListenPort(0);
        config.setServerSelectorThreads(1);
        config.setServerWorkerThreads(1);
        config.setServerCallbackExecutorThreads(1);
        NettyRemotingServer server = new NettyRemotingServer(config);
        servers.add(server);
        return server;
    }

    private String start(NettyRemotingServer server) {
        server.start();
        return "127.0.0.1:" + server.localListenPort();
    }

    private static RemotingCommand success(byte[] body) {
        RemotingCommand response = RemotingCommand.createResponseCommand(ResponseCode.SUCCESS, null);
        response.setBody(body);
        return response;
    }
}
