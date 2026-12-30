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

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.auth.authorization.context.DefaultAuthorizationContext;
import org.apache.rocketmq.auth.authorization.factory.AuthorizationFactory;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.broker.client.ProducerManager;
import org.apache.rocketmq.broker.transaction.TransactionCheckSender;
import org.apache.rocketmq.client.impl.ClientRemotingProcessor;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.utils.NetworkUtil;
import org.apache.rocketmq.common.utils.ThreadUtils;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.proxy.common.channel.ChannelHelper;
import org.apache.rocketmq.proxy.common.utils.ProxyUtils;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.proxy.service.metadata.MetadataService;
import org.apache.rocketmq.remoting.exception.RemotingCommandException;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.header.CheckTransactionStateRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.NotifyUnsubscribeLiteRequestHeader;

public class ProxyClientRemotingProcessor extends ClientRemotingProcessor {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.PROXY_LOGGER_NAME);
    private final ProducerManager producerManager;
    private final ClusterConsumerManager consumerManager;
    private final AuthConfig authConfig;
    private final MetadataService metadataService;
    private final Executor checkExecutor;

    public ProxyClientRemotingProcessor(ProducerManager producerManager, ClusterConsumerManager consumerManager,
        AuthConfig authConfig, MetadataService metadataService, Executor checkExecutor) {
        super(null);
        this.producerManager = producerManager;
        this.consumerManager = consumerManager;
        this.authConfig = authConfig;
        this.metadataService = metadataService;
        this.checkExecutor = checkExecutor;
    }

    public static ExecutorService createTransactionCheckExecutor() {
        return ThreadUtils.newThreadPoolExecutor(2, 5, 100, TimeUnit.SECONDS, new ArrayBlockingQueue<>(2000),
            "TransactionCheckAuthorization", true);
    }

    protected AuthConfig prepareTransactionCheck(Channel channel, DefaultAuthorizationContext context) {
        return authConfig;
    }

    private void authorizeTransactionCheck(Channel channel, DefaultAuthorizationContext context) {
        AuthConfig config = prepareTransactionCheck(channel, context);
        if (config == null) {
            throw new IllegalStateException("Missing transaction check authorization configuration");
        }
        AuthorizationFactory.getEvaluator(config, () -> metadataService).evaluate(Collections.singletonList(context));
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request)
        throws RemotingCommandException {
        if (request.getCode() == RequestCode.CHECK_TRANSACTION_STATE) {
            return this.checkTransactionState(ctx, request);
        } else if (request.getCode() == RequestCode.NOTIFY_UNSUBSCRIBE_LITE) {
            return this.notifyUnsubscribeLite(ctx, request);
        }
        return null;
    }

    @Override
    public RemotingCommand checkTransactionState(ChannelHandlerContext ctx,
        RemotingCommand request) throws RemotingCommandException {
        final ByteBuffer byteBuffer = ByteBuffer.wrap(request.getBody());
        final MessageExt messageExt = MessageDecoder.decode(byteBuffer, true, false, false);
        if (messageExt != null) {
            final String group = messageExt.getProperty(MessageConst.PROPERTY_PRODUCER_GROUP);
            if (group != null) {
                CheckTransactionStateRequestHeader requestHeader =
                    (CheckTransactionStateRequestHeader) request.decodeCommandCustomHeader(CheckTransactionStateRequestHeader.class);
                request.writeCustomHeader(requestHeader);
                request.addExtField(ProxyUtils.BROKER_ADDR, NetworkUtil.socketAddress2String(ctx.channel().remoteAddress()));
                boolean strict = authConfig != null && authConfig.requiresTransactionCheckAuthorization();
                Runnable forward = () -> {
                    if (!TransactionCheckSender.send(producerManager, group, messageExt.getTopic(), authConfig,
                        this::authorizeTransactionCheck, channel -> channel.writeAndFlush(request))) {
                        log.warn("check transaction failed, {}. groupId={}, requestHeader:{}",
                            strict ? "no eligible channel" : "channel is empty", group, requestHeader);
                    }
                };
                if (strict) {
                    if (checkExecutor == null) {
                        log.warn("Transaction check executor missing. groupId={}", group);
                        return null;
                    }
                    try {
                        checkExecutor.execute(forward);
                    } catch (RejectedExecutionException e) {
                        log.warn("Transaction check executor unavailable. groupId={}", group);
                    }
                } else {
                    forward.run();
                }
            }
        }
        return null;
    }

    /**
     * one way, return null response
     */
    public RemotingCommand notifyUnsubscribeLite(ChannelHandlerContext ctx,
        RemotingCommand request) throws RemotingCommandException {
        NotifyUnsubscribeLiteRequestHeader requestHeader =
            request.decodeCommandCustomHeader(NotifyUnsubscribeLiteRequestHeader.class);
        request.writeCustomHeader(requestHeader);
        final String clientId = requestHeader.getClientId();
        final String group = requestHeader.getConsumerGroup();
        if (StringUtils.isBlank(clientId) || StringUtils.isBlank(group)) {
            log.warn("notifyUnsubscribeLite clientId or group is null. {}", requestHeader);
            return null;
        }
        ConsumerGroupInfo groupInfo = consumerManager.getConsumerGroupInfo(group);
        Channel channel = null;
        if (groupInfo != null) {
            for (ClientChannelInfo candidate : groupInfo.getChannelInfoTable().values()) {
                if (!clientId.equals(candidate.getClientId()) || ChannelHelper.isRemote(candidate.getChannel())) {
                    continue;
                }
                if (channel != null) {
                    log.warn("notifyUnsubscribeLite found multiple local channels. group={}, clientId={}", group, clientId);
                    return null;
                }
                channel = candidate.getChannel();
            }
        }
        if (channel == null) {
            log.warn("notifyUnsubscribeLite found no local channel. group={}, clientId={}", group, clientId);
            return null;
        }
        if (channel instanceof RemoteChannel) {
            // The client is connected to another proxy, and SimpleChannel reports a successful write while
            // dropping the message, so the notification never reaches the client. The broker re-notifies on
            // every full subscription sync until the client converges.
            log.warn("notifyUnsubscribeLite dropped, client channel is remote. remoteProxyIp={}, {}",
                ((RemoteChannel) channel).getRemoteProxyIp(), requestHeader);
            return null;
        }
        channel.writeAndFlush(request);
        return null;
    }
}
