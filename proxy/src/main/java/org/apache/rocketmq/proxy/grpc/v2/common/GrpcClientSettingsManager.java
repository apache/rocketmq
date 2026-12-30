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

package org.apache.rocketmq.proxy.grpc.v2.common;

import apache.rocketmq.v2.Address;
import apache.rocketmq.v2.AddressScheme;
import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.CustomizedBackoff;
import apache.rocketmq.v2.Endpoints;
import apache.rocketmq.v2.ExponentialBackoff;
import apache.rocketmq.v2.Metric;
import apache.rocketmq.v2.Settings;
import com.google.protobuf.Duration;
import com.google.protobuf.util.Durations;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.lite.LiteSubscriptionAction;
import org.apache.rocketmq.common.lite.LiteSubscriptionDTO;
import org.apache.rocketmq.common.utils.StartAndShutdown;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.config.MetricCollectorMode;
import org.apache.rocketmq.proxy.config.ProxyConfig;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcChannelManager;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.apache.rocketmq.remoting.protocol.subscription.CustomizedRetryPolicy;
import org.apache.rocketmq.remoting.protocol.subscription.ExponentialRetryPolicy;
import org.apache.rocketmq.remoting.protocol.subscription.GroupRetryPolicy;
import org.apache.rocketmq.remoting.protocol.subscription.GroupRetryPolicyType;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;

public class GrpcClientSettingsManager extends ServiceThread implements StartAndShutdown {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.PROXY_LOGGER_NAME);
    private final Map<String, Settings> clientSettings = new ConcurrentHashMap<>();
    private volatile GrpcChannelManager channelManager;

    private final MessagingProcessor messagingProcessor;

    public GrpcClientSettingsManager(MessagingProcessor messagingProcessor) {
        this.messagingProcessor = messagingProcessor;
    }

    public void setChannelManager(GrpcChannelManager channelManager) {
        this.channelManager = channelManager;
    }

    public Settings getStoredClientSettings(String sessionKey) {
        return clientSettings.get(sessionKey);
    }

    public Settings getRawClientSettings(String sessionKey) {
        return getStoredClientSettings(sessionKey);
    }

    private static final String RECEIVE_SETTINGS = GrpcClientSettingsManager.class.getName() + ".receive";

    public static void setReceiveSettings(ProxyContext ctx, Settings settings, SubscriptionGroupConfig config) {
        ctx.withVal(RECEIVE_SETTINGS, mergeSubscriptionData(settings, config));
    }

    public Settings getClientSettings(ProxyContext ctx) {
        Settings receive = ctx.getVal(RECEIVE_SETTINGS);
        return receive != null ? receive : getClientSettings(ctx, clientSettings.get(ctx.getSessionKey()));
    }

    public Settings getClientSettings(ProxyContext ctx, Settings settings) {
        if (settings == null) {
            return null;
        }
        if (settings.hasPublishing()) {
            settings = mergeProducerData(settings);
        } else if (settings.hasSubscription()) {
            settings = mergeSubscriptionData(ctx, settings, settings.getSubscription().getGroup().getName());
        }
        return mergeMetric(settings);
    }

    protected static Settings mergeProducerData(Settings settings) {
        ProxyConfig config = ConfigurationManager.getProxyConfig();
        Settings.Builder builder = settings.toBuilder();

        builder.getBackoffPolicyBuilder()
            .setMaxAttempts(config.getGrpcClientProducerMaxAttempts())
            .setExponentialBackoff(ExponentialBackoff.newBuilder()
                .setInitial(Durations.fromMillis(config.getGrpcClientProducerBackoffInitialMillis()))
                .setMax(Durations.fromMillis(config.getGrpcClientProducerBackoffMaxMillis()))
                .setMultiplier(config.getGrpcClientProducerBackoffMultiplier())
                .build());

        builder.getPublishingBuilder()
            .setValidateMessageType(config.isEnableTopicMessageTypeCheck())
            .setMaxBodySize(config.getMaxMessageSize());
        return builder.build();
    }

    protected Settings mergeSubscriptionData(ProxyContext ctx, Settings settings, String consumerGroup) {
        SubscriptionGroupConfig config = this.messagingProcessor.getSubscriptionGroupConfig(ctx, consumerGroup);
        if (config == null) {
            return settings;
        }

        return mergeSubscriptionData(settings, config);
    }

    protected Settings mergeMetric(Settings settings) {
        // Construct metric according to the proxy config
        final ProxyConfig proxyConfig = ConfigurationManager.getProxyConfig();
        final MetricCollectorMode metricCollectorMode =
            MetricCollectorMode.getEnumByString(proxyConfig.getMetricCollectorMode());
        final String metricCollectorAddress = proxyConfig.getMetricCollectorAddress();
        final Metric.Builder metricBuilder = Metric.newBuilder();
        switch (metricCollectorMode) {
            case ON:
                final String[] split = metricCollectorAddress.split(":");
                final String host = split[0];
                final int port = Integer.parseInt(split[1]);
                Address address = Address.newBuilder().setHost(host).setPort(port).build();
                final Endpoints endpoints = Endpoints.newBuilder().setScheme(AddressScheme.IPv4)
                    .addAddresses(address).build();
                metricBuilder.setOn(true).setEndpoints(endpoints);
                break;
            case PROXY:
                metricBuilder.setOn(true).setEndpoints(settings.getAccessPoint());
                break;
            case OFF:
            default:
                metricBuilder.setOn(false);
                break;
        }
        Metric metric = metricBuilder.build();
        return settings.toBuilder().setMetric(metric).build();
    }

    protected static Settings mergeSubscriptionData(Settings settings, SubscriptionGroupConfig groupConfig) {
        Settings.Builder resultSettingsBuilder = settings.toBuilder();
        ProxyConfig proxyConfig = ConfigurationManager.getProxyConfig();

        resultSettingsBuilder.getSubscriptionBuilder()
            .setReceiveBatchSize(proxyConfig.getGrpcClientConsumerLongPollingBatchSize())
            .setLongPollingTimeout(Durations.fromMillis(proxyConfig.getGrpcClientConsumerMaxLongPollingTimeoutMillis()))
            .setFifo(groupConfig.isConsumeMessageOrderly())
            // client-side lite subscription quota limit
            .setLiteSubscriptionQuota(groupConfig.getLiteSubClientQuota())
            .setMaxLiteTopicSize(proxyConfig.getMaxLiteTopicSize());

        resultSettingsBuilder.getBackoffPolicyBuilder().setMaxAttempts(groupConfig.getRetryMaxTimes() + 1);

        GroupRetryPolicy groupRetryPolicy = groupConfig.getGroupRetryPolicy();
        if (groupRetryPolicy.getType().equals(GroupRetryPolicyType.EXPONENTIAL)) {
            ExponentialRetryPolicy exponentialRetryPolicy = groupRetryPolicy.getExponentialRetryPolicy();
            if (exponentialRetryPolicy == null) {
                exponentialRetryPolicy = new ExponentialRetryPolicy();
            }
            resultSettingsBuilder.getBackoffPolicyBuilder().setExponentialBackoff(convertToExponentialBackoff(exponentialRetryPolicy));
        } else {
            CustomizedRetryPolicy customizedRetryPolicy = groupRetryPolicy.getCustomizedRetryPolicy();
            if (customizedRetryPolicy == null) {
                customizedRetryPolicy = new CustomizedRetryPolicy();
            }
            resultSettingsBuilder.getBackoffPolicyBuilder().setCustomizedBackoff(convertToCustomizedRetryPolicy(customizedRetryPolicy));
        }

        return resultSettingsBuilder.build();
    }

    protected static ExponentialBackoff convertToExponentialBackoff(ExponentialRetryPolicy retryPolicy) {
        return ExponentialBackoff.newBuilder()
            .setInitial(Durations.fromMillis(retryPolicy.getInitial()))
            .setMax(Durations.fromMillis(retryPolicy.getMax()))
            .setMultiplier(retryPolicy.getMultiplier())
            .build();
    }

    protected static CustomizedBackoff convertToCustomizedRetryPolicy(CustomizedRetryPolicy retryPolicy) {
        List<Duration> durationList = Arrays.stream(retryPolicy.getNext())
            .mapToObj(Durations::fromMillis).collect(Collectors.toList());
        return CustomizedBackoff.newBuilder()
            .addAllNext(durationList)
            .build();
    }

    public void updateClientSettings(ProxyContext ctx, String sessionKey, Settings settings) {
        storeClientSettings(sessionKey, prepareClientSettings(ctx, settings));
    }

    public Settings prepareClientSettings(ProxyContext ctx, Settings settings) {
        if (settings.hasSubscription()) {
            settings = createDefaultConsumerSettingsBuilder().mergeFrom(settings).build();
        }
        return settings;
    }

    public void storeClientSettings(String sessionKey, Settings settings) {
        clientSettings.put(sessionKey, settings);
    }

    protected Settings.Builder createDefaultConsumerSettingsBuilder() {
        return mergeSubscriptionData(Settings.newBuilder().getDefaultInstanceForType(), new SubscriptionGroupConfig())
            .toBuilder();
    }

    public void removeClientSettings(String sessionKey) {
        clientSettings.remove(sessionKey);
    }

    public Settings removeAndGetRawClientSettings(String sessionKey) {
        return clientSettings.remove(sessionKey);
    }

    public Settings removeAndGetClientSettings(ProxyContext ctx) {
        Settings settings = this.removeAndGetRawClientSettings(ctx.getSessionKey());
        if (settings == null) {
            return null;
        }
        if (settings.hasSubscription()) {
            settings = mergeSubscriptionData(ctx, settings, settings.getSubscription().getGroup().getName());
        }
        return mergeMetric(settings);
    }

    @Override
    public String getServiceName() {
        return "GrpcClientSettingsManagerCleaner";
    }

    public static LiteSubscriptionDTO buildLiteRemoval(String clientId, Settings settings) {
        if (settings == null || settings.getSubscription().getSubscriptionsCount() == 0) {
            return null;
        }
        if (settings.getClientType() != ClientType.LITE_PUSH_CONSUMER
            && settings.getClientType() != ClientType.LITE_SIMPLE_CONSUMER) {
            return null;
        }
        return new LiteSubscriptionDTO()
            .setAction(LiteSubscriptionAction.COMPLETE_REMOVE)
            .setClientId(clientId)
            .setGroup(settings.getSubscription().getGroup().getName())
            .setTopic(settings.getSubscription().getSubscriptions(0).getTopic().getName());
    }

    /**
     * Remove all lite subscriptions when client offline.
     * 
     * @param ctx       Proxy context
     * @param clientId  Client identifier
     * @param settings  Current client settings, if available
     */
    public void offlineClientLiteSubscription(ProxyContext ctx, String clientId, Settings settings) {
        try {
            LiteSubscriptionDTO liteSubscriptionDTO = buildLiteRemoval(clientId,
                settings == null ? getRawClientSettings(ctx.getSessionKey()) : settings);
            if (liteSubscriptionDTO == null) {
                return;
            }
            String topic = liteSubscriptionDTO.getTopic();
            String group = liteSubscriptionDTO.getGroup();
            log.info("offlineClientLiteSubscription, topic:{}, group:{}, clientId:{}", topic, group, clientId);
            this.messagingProcessor.syncLiteSubscription(ctx, liteSubscriptionDTO, java.time.Duration.ofSeconds(2).toMillis())
                .whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        log.error("offlineClientLiteSubscription failed, topic:{}, group:{}, clientId:{}",
                            topic, group, clientId, throwable);
                    }
                });
        } catch (Exception e) {
            log.error("offlineClientLiteSubscription error, clientId:{}, settings:{}", clientId, settings, e);
        }
    }

    @Override
    public void run() {
        while (!this.isStopped()) {
            this.waitForRunning(TimeUnit.SECONDS.toMillis(5));
        }
    }

    @Override
    protected void onWaitEnd() {
        GrpcChannelManager manager = channelManager;
        if (manager == null) {
            return;
        }
        clientSettings.forEach((sessionKey, settings) -> {
            if (!settings.hasSubscription()) {
                return;
            }
            GrpcClientChannel channel = null;
            try {
                String group = settings.getSubscription().getGroup().getName();
                synchronized (GrpcChannelManager.sessionLock(sessionKey)) {
                    if (clientSettings.get(sessionKey) != settings) {
                        return;
                    }
                    channel = manager.getChannel(sessionKey);
                    ConsumerGroupInfo groupInfo = messagingProcessor.getConsumerGroupInfo(
                        ProxyContext.createForInner(getClass()), group);
                    if (channel != null && groupInfo != null && groupInfo.getChannelInfoTable().containsKey(channel)) {
                        return;
                    }
                    if (!clientSettings.remove(sessionKey, settings)) {
                        return;
                    }
                }
                log.info("remove unused grpc client settings. group:{}, clientId:{}, clientType:{}",
                    group, channel == null ? null : channel.getClientId(), settings.getClientType());
            } catch (Throwable t) {
                log.error("check expired grpc client settings failed. clientId:{}", channel == null ? null : channel.getClientId(), t);
            }
        });
    }
}
