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

package org.apache.rocketmq.proxy.service.sysmessage;

import com.alibaba.fastjson2.JSON;
import io.netty.channel.Channel;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupEvent;
import org.apache.rocketmq.broker.client.ConsumerIdsChangeListener;
import org.apache.rocketmq.broker.client.ConsumerManager;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.impl.mqclient.MQClientAPIFactory;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.thread.ThreadPoolMonitor;
import org.apache.rocketmq.proxy.common.channel.ChannelHelper;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.config.ProxyConfig;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcChannelManager;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.proxy.service.admin.AdminService;
import org.apache.rocketmq.proxy.service.route.TopicRouteService;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.netty.AttributeKeys;
import org.apache.rocketmq.remoting.protocol.heartbeat.ConsumeType;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.remoting.protocol.heartbeat.SubscriptionData;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class HeartbeatSyncer extends AbstractSystemMessageSyncer {

    protected ThreadPoolExecutor threadPoolExecutor;
    protected ConsumerManager consumerManager;
    protected final Map<String /* group @ channelId as longText */, RemoteChannel> remoteChannelMap = new ConcurrentHashMap<>();
    protected String localProxyId;
    private volatile HeartbeatSendHandler beforeSend;
    private volatile HeartbeatReceiveHandler beforeProcess;

    public HeartbeatSyncer(TopicRouteService topicRouteService, AdminService adminService,
                           ConsumerManager consumerManager, MQClientAPIFactory mqClientAPIFactory, RPCHook rpcHook) {
        this(topicRouteService, adminService, consumerManager, mqClientAPIFactory, rpcHook, null);
    }

    public HeartbeatSyncer(TopicRouteService topicRouteService, AdminService adminService,
        ConsumerManager consumerManager, MQClientAPIFactory mqClientAPIFactory, RPCHook rpcHook,
        ExecutorService consumeExecutor) {
        super(topicRouteService, adminService, mqClientAPIFactory, rpcHook, consumeExecutor);
        this.consumerManager = consumerManager;
        this.localProxyId = buildLocalProxyId();
        this.init();
    }

    protected void init() {
        ProxyConfig proxyConfig = ConfigurationManager.getProxyConfig();
        this.threadPoolExecutor = ThreadPoolMonitor.createAndMonitor(
            proxyConfig.getHeartbeatSyncerThreadPoolNums(),
            proxyConfig.getHeartbeatSyncerThreadPoolNums(),
            1,
            TimeUnit.MINUTES,
            "HeartbeatSyncer",
            proxyConfig.getHeartbeatSyncerThreadPoolQueueCapacity()
        );
        this.consumerManager.appendConsumerIdsChangeListener(new ConsumerIdsChangeListener() {
            @Override
            public void handle(ConsumerGroupEvent event, String group, Object... args) {
                processConsumerGroupEvent(event, group, args);
            }

            @Override
            public void shutdown() {

            }
        });
    }

    public void setHeartbeatSyncerDataHandlers(HeartbeatSendHandler beforeSend,
        HeartbeatReceiveHandler beforeProcess) {
        this.beforeSend = beforeSend;
        this.beforeProcess = beforeProcess;
    }

    private void prepareHeartbeatData(HeartbeatSyncerData data, Channel channel) {
        HeartbeatSendHandler handler = this.beforeSend;
        if (handler != null) {
            try {
                // Update extensions from a copy only after the callback succeeds.
                Map<String, String> extInfo = data.getExtInfo() == null ? new HashMap<>() : new HashMap<>(data.getExtInfo());
                handler.accept(data.getGroup(), extInfo, channel);
                data.setExtInfo(extInfo.isEmpty() ? null : extInfo);
            } catch (Exception e) {
                log.warn("Prepare heartbeat extension failed, group:{}", data.getGroup(), e);
            }
        }
    }

    private void processHeartbeatData(HeartbeatSyncerData data, Channel channel) {
        HeartbeatReceiveHandler handler = this.beforeProcess;
        if (handler != null) {
            try {
                handler.accept(data.getGroup(), data.getExtInfo(), channel);
            } catch (Exception e) {
                log.warn("Process heartbeat extension failed, group:{}", data.getGroup(), e);
            }
        }
    }

    @Override
    public void shutdown() throws Exception {
        this.threadPoolExecutor.shutdown();
        super.shutdown();
    }

    protected void processConsumerGroupEvent(ConsumerGroupEvent event, String group, Object... args) {
        if (event == ConsumerGroupEvent.CLIENT_UNREGISTER) {
            if (args == null || args.length < 1) {
                return;
            }
            if (args[0] instanceof ClientChannelInfo) {
                ClientChannelInfo clientChannelInfo = (ClientChannelInfo) args[0];
                if (ChannelHelper.isRemote(clientChannelInfo.getChannel())) {
                    Channel channel = clientChannelInfo.getChannel();
                    remoteChannelMap.remove(buildKey(group, channel), channel);
                } else {
                    onConsumerUnRegister(group, clientChannelInfo);
                }
            }
        }
    }

    private boolean shouldBroadcast(ClientChannelInfo info) {
        return info != null && !(info.getRegistration() instanceof GrpcClientChannel.LocalConsumerRegistration)
            && !ChannelHelper.isRemote(info.getChannel());
    }

    private RemoteChannel snapshotChannel(ClientChannelInfo info, boolean registering) {
        if (!(info.getChannel() instanceof GrpcClientChannel) || info.getRegistration() == null) {
            return RemoteChannel.create(info.getChannel());
        }
        GrpcClientChannel channel = (GrpcClientChannel) info.getChannel();
        // Registration queues this task before the registering stream publishes its Settings.
        synchronized (GrpcChannelManager.sessionLock(channel.getSessionKey())) {
            if (info.getRegistration() != channel.getRegistration() || registering && !channel.isOpen()) {
                return null;
            }
            return RemoteChannel.create(channel);
        }
    }

    public void onConsumerRegister(String consumerGroup, ClientChannelInfo clientChannelInfo,
        ConsumeType consumeType, MessageModel messageModel, ConsumeFromWhere consumeFromWhere,
        Set<SubscriptionData> subList) {
        if (!shouldBroadcast(clientChannelInfo)) {
            return;
        }
        try {
            this.threadPoolExecutor.submit(() -> {
                try {
                    RemoteChannel remoteChannel = snapshotChannel(clientChannelInfo, true);
                    if (remoteChannel == null) {
                        return;
                    }
                    HeartbeatSyncerData data = new HeartbeatSyncerData(
                        HeartbeatType.REGISTER,
                        clientChannelInfo.getClientId(),
                        clientChannelInfo.getLanguage(),
                        clientChannelInfo.getVersion(),
                        consumerGroup,
                        consumeType,
                        messageModel,
                        consumeFromWhere,
                        localProxyId,
                        remoteChannel.encode()
                    );
                    data.setSubscriptionDataSet(subList);
                    prepareHeartbeatData(data, clientChannelInfo.getChannel());

                    log.debug("sync register heart beat. topic:{}, data:{}", this.getBroadcastTopicName(), data);
                    this.sendSystemMessage(data);
                } catch (Throwable t) {
                    log.error("heartbeat register broadcast failed. group:{}, clientChannelInfo:{}, consumeType:{}, messageModel:{}, consumeFromWhere:{}, subList:{}",
                        consumerGroup, clientChannelInfo, consumeType, messageModel, consumeFromWhere, subList, t);
                }
            });
        } catch (Throwable t) {
            log.error("heartbeat submit register broadcast failed. group:{}, clientChannelInfo:{}, consumeType:{}, messageModel:{}, consumeFromWhere:{}, subList:{}",
                consumerGroup, clientChannelInfo, consumeType, messageModel, consumeFromWhere, subList, t);
        }
    }

    public void onConsumerUnRegister(String consumerGroup, ClientChannelInfo clientChannelInfo) {
        if (!shouldBroadcast(clientChannelInfo)) {
            return;
        }
        try {
            this.threadPoolExecutor.submit(() -> {
                try {
                    RemoteChannel remoteChannel = snapshotChannel(clientChannelInfo, false);
                    if (remoteChannel == null) {
                        return;
                    }
                    HeartbeatSyncerData data = new HeartbeatSyncerData(
                        HeartbeatType.UNREGISTER,
                        clientChannelInfo.getClientId(),
                        clientChannelInfo.getLanguage(),
                        clientChannelInfo.getVersion(),
                        consumerGroup,
                        null,
                        null,
                        null,
                        localProxyId,
                        remoteChannel.encode()
                    );

                    prepareHeartbeatData(data, clientChannelInfo.getChannel());
                    log.debug("sync unregister heart beat. topic:{}, data:{}", this.getBroadcastTopicName(), data);
                    this.sendSystemMessage(data);
                } catch (Throwable t) {
                    log.error("heartbeat unregister broadcast failed. group:{}, clientChannelInfo:{}, consumeType:{}",
                        consumerGroup, clientChannelInfo, t);
                }
            });
        } catch (Throwable t) {
            log.error("heartbeat submit unregister broadcast failed. group:{}, clientChannelInfo:{}, consumeType:{}",
                consumerGroup, clientChannelInfo, t);
        }
    }

    @Override
    public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
        if (msgs == null || msgs.isEmpty()) {
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        }

        for (MessageExt msg : msgs) {
            try {
                HeartbeatSyncerData data = JSON.parseObject(new String(msg.getBody(), StandardCharsets.UTF_8), HeartbeatSyncerData.class);
                if (data.getLocalProxyId().equals(localProxyId)) {
                    continue;
                }

                RemoteChannel decodedChannel = RemoteChannel.decode(data.getChannelData());
                if (decodedChannel == null || data.getHeartbeatType() == null) {
                    continue;
                }
                String key = buildKey(data.getGroup(), decodedChannel);
                boolean registering = data.getHeartbeatType() == HeartbeatType.REGISTER;
                if (decodedChannel.getSessionId() != null) {
                    decodedChannel.attr(AttributeKeys.CLIENT_ID_KEY).set(data.getClientId());
                }
                RemoteChannel channel = registering ? remoteChannelMap.computeIfAbsent(key, k -> decodedChannel)
                    : remoteChannelMap.getOrDefault(key, decodedChannel);
                // Only Settings may change within a remote session. Never borrow a prior heartbeat's owner.
                if (!Objects.equals(channel.getSessionId(), decodedChannel.getSessionId())
                    || !Objects.equals(channel.getSessionKeyHash(), decodedChannel.getSessionKeyHash())
                    || !Objects.equals(channel.getInstanceId(), decodedChannel.getInstanceId())
                    || channel.getSessionId() != null
                    && !Objects.equals(channel.attr(AttributeKeys.CLIENT_ID_KEY).get(), data.getClientId())) {
                    continue;
                }
                if (registering || channel.getSessionId() == null) {
                    channel.setExtendAttribute(decodedChannel.getChannelExtendAttribute());
                }
                processHeartbeatData(data, channel);
                ClientChannelInfo clientChannelInfo = new ClientChannelInfo(
                    channel,
                    data.getClientId(),
                    data.getLanguage(),
                    data.getVersion()
                );
                log.debug("start process remote channel. data:{}, clientChannelInfo:{}", data, clientChannelInfo);
                if (registering) {
                    this.consumerManager.registerConsumer(
                        data.getGroup(),
                        clientChannelInfo,
                        data.getConsumeType(),
                        data.getMessageModel(),
                        data.getConsumeFromWhere(),
                        data.getSubscriptionDataSet(),
                        false
                    );
                } else {
                    this.consumerManager.unregisterConsumer(
                        data.getGroup(),
                        clientChannelInfo,
                        false
                    );
                }
            } catch (Throwable t) {
                log.error("heartbeat consume message failed. msg:{}, data:{}", msg, new String(msg.getBody(), StandardCharsets.UTF_8), t);
            }
        }

        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
    }

    private String buildLocalProxyId() {
        ProxyConfig proxyConfig = ConfigurationManager.getProxyConfig();
        // use local address, remoting port and grpc port to build unique local proxy Id
        return proxyConfig.getLocalServeAddr() + "%" + proxyConfig.getRemotingListenPort() + "%" + proxyConfig.getGrpcServerPort();
    }

    private static String buildKey(String group, Channel channel) {
        return group + "@" + channel.id().asLongText();
    }

    @FunctionalInterface
    public interface HeartbeatSendHandler {
        void accept(String group, Map<String, String> extInfo, Channel channel);
    }

    @FunctionalInterface
    public interface HeartbeatReceiveHandler {
        // Keep core heartbeat fields inaccessible while allowing connection metadata to be attached.
        void accept(String group, Map<String, String> extInfo, Channel channel);
    }
}
