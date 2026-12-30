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
package org.apache.rocketmq.broker.transaction;

import io.netty.channel.Channel;
import java.util.Collections;
import java.util.Map;
import java.util.function.BiConsumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.auth.authentication.model.User;
import org.apache.rocketmq.auth.authorization.context.DefaultAuthorizationContext;
import org.apache.rocketmq.auth.authorization.exception.AuthorizationException;
import org.apache.rocketmq.auth.authorization.factory.AuthorizationFactory;
import org.apache.rocketmq.auth.authorization.model.Resource;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ProducerManager;
import org.apache.rocketmq.common.action.Action;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.header.CheckTransactionStateRequestHeader;

public final class TransactionCheckSender {
    private static final Logger LOG = LoggerFactory.getLogger(LoggerName.TRANSACTION_LOGGER_NAME);

    private final String topic;
    private final BiConsumer<Channel, DefaultAuthorizationContext> authorize;
    private TransactionCheckChannel recipient;
    private Object binding;

    private TransactionCheckSender(String topic, BiConsumer<Channel, DefaultAuthorizationContext> authorize) {
        this.topic = topic;
        this.authorize = authorize;
    }

    public static boolean send(BrokerController broker, String group, CheckTransactionStateRequestHeader header,
        MessageExt message) throws Exception {
        AuthConfig config = broker.getAuthConfig();
        return send(broker.getProducerManager(), group, message.getTopic(), config,
            (channel, context) -> AuthorizationFactory.getEvaluator(config).evaluate(Collections.singletonList(context)),
            channel -> broker.getBroker2Client().checkProducerTransactionState(group, channel, header, message));
    }

    public static <E extends Exception> boolean send(ProducerManager manager, String group, String topic,
        AuthConfig config, BiConsumer<Channel, DefaultAuthorizationContext> authorize, Sender<E> sender) throws E {
        if (config == null || !config.requiresTransactionCheckAuthorization()) {
            Channel channel = manager.getAvailableChannel(group);
            if (channel == null) {
                return false;
            }
            sender.send(channel);
            return true;
        }
        if (StringUtils.isBlank(topic) || StringUtils.isBlank(group)) {
            return false;
        }
        TransactionCheckSender check = new TransactionCheckSender(topic, authorize);
        Channel channel = manager.getAvailableChannel(group, check::canReceive);
        if (channel == null) {
            return false;
        }
        // Authorization can block on metadata. Hold the binding lock only for the snapshot and the actual write.
        synchronized (check.recipient.transactionCheckLock()) {
            Map<Channel, ClientChannelInfo> members = manager.getGroupChannelTable().get(group);
            if (check.binding != check.recipient.transactionCheckBinding()
                || members == null || !members.containsKey(channel) || !channel.isActive()) {
                return false;
            }
            sender.send(channel);
            return true;
        }
    }

    private boolean canReceive(Channel channel) {
        TransactionCheckChannel candidate = channel instanceof TransactionCheckChannel
            ? (TransactionCheckChannel) channel : () -> channel;
        try {
            String username;
            String remote;
            Object snapshot;
            synchronized (candidate.transactionCheckLock()) {
                snapshot = candidate.transactionCheckBinding();
                username = candidate.transactionCheckPrincipal();
                remote = candidate.transactionCheckRemoteAddress();
            }
            if (snapshot == null || StringUtils.isBlank(username)) {
                return false;
            }
            DefaultAuthorizationContext context = DefaultAuthorizationContext.of(User.of(username),
                Resource.ofTopic(topic), Action.PUB, StringUtils.substringBeforeLast(remote, ":"));
            context.setRpcCode(String.valueOf(RequestCode.CHECK_TRANSACTION_STATE));
            authorize.accept(channel, context);
            recipient = candidate;
            binding = snapshot;
            return true;
        } catch (AuthorizationException e) {
            LOG.debug("Transaction check authorization failed for topic {}", topic, e);
            return false;
        } catch (RuntimeException e) {
            LOG.warn("Unexpected transaction check authorization error for topic {}", topic, e);
            return false;
        }
    }

    @FunctionalInterface
    public interface Sender<E extends Exception> {
        void send(Channel channel) throws E;
    }
}
