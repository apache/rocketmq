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

package org.apache.rocketmq.proxy.service.client;

import com.alibaba.fastjson2.JSON;
import io.netty.channel.DefaultChannelId;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerIdsChangeListener;
import org.apache.rocketmq.client.impl.mqclient.MQClientAPIExt;
import org.apache.rocketmq.client.impl.mqclient.MQClientAPIFactory;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.proxy.config.InitConfigTest;
import org.apache.rocketmq.proxy.remoting.RemotingProxyOutClient;
import org.apache.rocketmq.proxy.remoting.channel.RemotingChannel;
import org.apache.rocketmq.proxy.service.admin.AdminService;
import org.apache.rocketmq.proxy.service.channel.SimpleChannel;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayService;
import org.apache.rocketmq.proxy.service.route.MessageQueueView;
import org.apache.rocketmq.proxy.service.route.TopicRouteService;
import org.apache.rocketmq.proxy.service.sysmessage.HeartbeatSyncerData;
import org.apache.rocketmq.proxy.service.sysmessage.HeartbeatType;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.heartbeat.ConsumeType;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.remoting.protocol.route.BrokerData;
import org.apache.rocketmq.remoting.protocol.route.QueueData;
import org.apache.rocketmq.remoting.protocol.route.TopicRouteData;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ClusterConsumerManagerTest extends InitConfigTest {
    private static final String GROUP = "group";
    private static final String GROUP2 = "group2";
    private static final String CLIENT_ID = "clientId";

    @Mock
    private TopicRouteService topicRouteService;
    @Mock
    private AdminService adminService;
    @Mock
    private MQClientAPIFactory mqClientAPIFactory;
    @Mock
    private MQClientAPIExt mqClientAPIExt;
    @Mock
    private ConsumerIdsChangeListener consumerIdsChangeListener;

    private final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
    private ClusterConsumerManager consumerManager;

    @Before
    public void before() throws Throwable {
        super.before();
        when(mqClientAPIFactory.getClient()).thenReturn(mqClientAPIExt);
        TopicRouteData topicRouteData = new TopicRouteData();
        QueueData queueData = new QueueData();
        queueData.setReadQueueNums(8);
        queueData.setWriteQueueNums(8);
        queueData.setPerm(6);
        queueData.setBrokerName("broker-01");
        topicRouteData.getQueueDatas().add(queueData);
        BrokerData brokerData = new BrokerData();
        brokerData.setCluster("cluster");
        brokerData.setBrokerName("broker-01");
        HashMap<Long, String> brokerAddr = new HashMap<>();
        brokerAddr.put(0L, "127.0.0.1:10911");
        brokerData.setBrokerAddrs(brokerAddr);
        topicRouteData.getBrokerDatas().add(brokerData);
        when(topicRouteService.getAllMessageQueueView(any(), anyString()))
            .thenReturn(new MessageQueueView("foo", topicRouteData, null));
        SendResult sendResult = new SendResult();
        sendResult.setSendStatus(SendStatus.SEND_OK);
        doReturn(CompletableFuture.completedFuture(sendResult)).when(mqClientAPIExt)
            .sendMessageAsync(anyString(), anyString(), messageCaptor.capture(), any(), anyLong());

        consumerManager = new ClusterConsumerManager(topicRouteService, adminService, mqClientAPIFactory,
            consumerIdsChangeListener, 60_000, null);
    }

    @Test
    public void testUnregisterRegisteredClientBroadcastsOnce() throws Exception {
        ClientChannelInfo info = createLocalClientChannelInfo();
        register(GROUP, info);
        consumerManager.unregisterConsumer(GROUP, info, false);
        assertEquals(Collections.singletonList(GROUP), drainUnregisterBroadcastGroups());
    }

    @Test
    public void testUnregisterUnknownClientBroadcastsNothing() throws Exception {
        register(GROUP, createLocalClientChannelInfo());
        consumerManager.unregisterConsumer(GROUP, createLocalClientChannelInfo(), false);
        consumerManager.unregisterConsumer(GROUP2, createLocalClientChannelInfo(), false);
        assertTrue(drainUnregisterBroadcastGroups().isEmpty());
    }

    @Test
    public void testChannelCloseBroadcastsOncePerGroup() throws Exception {
        ClientChannelInfo info = createLocalClientChannelInfo();
        register(GROUP, info);
        register(GROUP2, info);
        consumerManager.doChannelCloseEvent("127.0.0.1:1234", info.getChannel());
        List<String> groups = drainUnregisterBroadcastGroups();
        Collections.sort(groups);
        assertEquals(Arrays.asList(GROUP, GROUP2), groups);
    }

    @Test
    public void testExpiryScanRacingUnregisterBroadcastsOnce() throws Exception {
        ClientChannelInfo info = spy(createLocalClientChannelInfo());
        AtomicBoolean scanning = new AtomicBoolean(false);
        AtomicBoolean raced = new AtomicBoolean(false);
        // Stub before register(): register starts the async REGISTER broadcast, which reads this spy.
        doAnswer(invocation -> {
            if (!scanning.get()) {
                return invocation.callRealMethod();
            }
            if (raced.compareAndSet(false, true)) {
                consumerManager.unregisterConsumer(GROUP, info, false);
            }
            return 0L;
        }).when(info).getLastUpdateTimestamp();
        register(GROUP, info);
        scanning.set(true);
        consumerManager.scanNotActiveChannel();
        assertTrue(raced.get());
        assertEquals(Collections.singletonList(GROUP), drainUnregisterBroadcastGroups());
    }

    private void register(String group, ClientChannelInfo info) {
        consumerManager.registerConsumer(group, info, ConsumeType.CONSUME_PASSIVELY, MessageModel.CLUSTERING,
            ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET, Collections.emptySet(), false);
    }

    private ClientChannelInfo createLocalClientChannelInfo() {
        SimpleChannel parent = new SimpleChannel(null, DefaultChannelId.newInstance(), "10.152.39.53:9768", "11.193.0.1:1210");
        RemotingChannel channel = new RemotingChannel(mock(RemotingProxyOutClient.class),
            mock(ProxyRelayService.class), parent, CLIENT_ID, Collections.emptySet());
        return new ClientChannelInfo(channel, CLIENT_ID, LanguageCode.JAVA, 4);
    }

    private List<String> drainUnregisterBroadcastGroups() throws Exception {
        ThreadPoolExecutor pool = (ThreadPoolExecutor) FieldUtils.readField(
            consumerManager.heartbeatSyncer, "threadPoolExecutor", true);
        pool.shutdown();
        assertTrue(pool.awaitTermination(3, TimeUnit.SECONDS));
        return messageCaptor.getAllValues().stream()
            .map(m -> JSON.parseObject(new String(m.getBody(), StandardCharsets.UTF_8), HeartbeatSyncerData.class))
            .filter(data -> data.getHeartbeatType() == HeartbeatType.UNREGISTER)
            .map(HeartbeatSyncerData::getGroup)
            .collect(Collectors.toList());
    }
}
