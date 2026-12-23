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
package org.apache.rocketmq.broker.processor;

import com.alibaba.fastjson2.JSONException;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.rocketmq.auth.authorization.builder.DefaultAuthorizationContextBuilder;
import org.apache.rocketmq.auth.authorization.exception.AuthorizationException;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.lite.LiteSubscriptionRegistry;
import org.apache.rocketmq.broker.metrics.BrokerMetricsManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.message.MessageRequestMode;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyDecoder;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RemotingSerializable;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.LockBatchResponseBody;
import org.apache.rocketmq.remoting.protocol.body.QueryAssignmentResponseBody;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.timer.TimerMessageStore;
import org.apache.rocketmq.store.timer.TimerMetrics;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BrokerRemotingJsonTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private BrokerController controller;
    private AdminBrokerProcessor admin;
    private EmbeddedChannel channel;
    private ChannelHandlerContext ctx;

    private void init(BrokerConfig config, AuthConfig auth) throws Exception {
        config.setBrokerConfigPath(folder.newFile("broker.conf").getAbsolutePath());
        MessageStoreConfig store = new MessageStoreConfig();
        store.setStorePathRootDir(folder.getRoot().getAbsolutePath());
        NettyServerConfig server = new NettyServerConfig();
        controller = new BrokerController(config, server, new NettyClientConfig(), store, auth);
        MessageStore messageStore = mock(MessageStore.class);
        when(messageStore.getMessageStoreConfig()).thenReturn(store);
        controller.setMessageStore(messageStore);
        admin = new AdminBrokerProcessor(controller);
        NettyServerConfig fast = (NettyServerConfig) server.clone();
        assertThat(fast.getRemotingJsonConfig()).isSameAs(controller.getRemotingJsonConfig());
        channel = new EmbeddedChannel(new NettyDecoder(fast.getRemotingJsonConfig()));
        ctx = channel.pipeline().firstContext();
    }

    @After
    public void cleanUp() {
        if (channel != null) {
            channel.finishAndReleaseAll();
        }
        if (controller != null) {
            controller.shutdown();
        }
    }

    @Test
    public void reloadOnExistingConnectionAndAuthorizationBuilder() throws Exception {
        AuthConfig auth = new AuthConfig();
        init(new BrokerConfig(), auth);
        DefaultAuthorizationContextBuilder builder = new DefaultAuthorizationContextBuilder(auth.clone());
        String header = "{\"code\":41,\"ext_fields\":{\"b\":\"T\"}}";
        String body = "{\"consumer_group\":\"G\",\"client_id\":\"C\","
            + "\"mq_set\":[{\"topic\":\"T\",\"broker_name\":\"B\",\"queue_id\":2}]}";
        RemotingCommand lock = request(RequestCode.LOCK_BATCH_MQ, body);
        assertThat(read(header).getExtFields()).isNull();
        assertThrows(AuthorizationException.class, () -> builder.build(ctx, lock));

        update("remotingJsonSupportSmartMatch=true");
        assertThat(read(header).getExtFields()).containsEntry("b", "T");
        assertThat(builder.build(ctx, lock)).hasSize(2);
        MessageQueue queue = new MessageQueue("T", "B", 2);
        RemotingCommand response = admin.processRequest(ctx, lock);
        assertThat(LockBatchResponseBody.decode(response.getBody(), LockBatchResponseBody.class)
            .getLockOKMQSet()).containsExactly(queue);
        assertThat(controller.getRebalanceLockManager().tryLock("G", queue, "other")).isFalse();
        RemotingCommand unlock = request(RequestCode.UNLOCK_BATCH_MQ, body);
        assertThat(builder.build(ctx, unlock)).hasSize(2);
        assertThat(admin.processRequest(ctx, unlock).getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(controller.getRebalanceLockManager().tryLock("G", queue, "other")).isTrue();

        update("remotingJsonSupportSmartMatch=false");
        assertThat(read(header).getExtFields()).isNull();
        assertThrows(AuthorizationException.class, () -> builder.build(ctx, unlock));
    }

    @Test
    public void reloadIndependentOptionsWithoutAuth() throws Exception {
        BrokerConfig config = new BrokerConfig();
        MixAll.properties2Object(MixAll.string2Properties("remotingJsonAllowUnQuotedFieldNames=true"), config);
        init(config, null);
        assertThat(read("{code:41}").getCode()).isEqualTo(RequestCode.LOCK_BATCH_MQ);
        byte[] body = "{\"body\":\"AQID\"}".getBytes(StandardCharsets.UTF_8);
        assertThrows(JSONException.class, () -> decode(body));
        update("remotingJsonBase64StringAsByteArray=true");
        assertThat(decode(body).getBody()).containsExactly(1, 2, 3);
        assertThat(read("{code:41,\"body\":\"AQID\"}").getCode()).isEqualTo(RequestCode.LOCK_BATCH_MQ);
        Properties persisted = MixAll.string2Properties(MixAll.file2String(config.getBrokerConfigPath()));
        assertThat(persisted).containsEntry("remotingJsonAllowUnQuotedFieldNames", "true")
            .containsEntry("remotingJsonBase64StringAsByteArray", "true")
            .containsEntry("remotingJsonSupportSmartMatch", "false").doesNotContainKey("remotingJsonConfig");
        update("remotingJsonAllowUnQuotedFieldNames=false");
        assertThrows(JSONException.class, () -> decode("{code:41}".getBytes(StandardCharsets.UTF_8)));
        assertThat(decode(body).getBody()).containsExactly(1, 2, 3);
        update("remotingJsonBase64StringAsByteArray=false");
        assertThrows(JSONException.class, () -> decode(body));
    }

    @Test
    public void registerProducerFromSnakeCaseHeartbeat() throws Exception {
        init(new BrokerConfig(), null);
        ClientManageProcessor clients = new ClientManageProcessor(controller);
        RemotingCommand heartbeat = request(RequestCode.HEART_BEAT,
            "{\"client_id\":\"C\",\"producer_data_set\":[{\"group_name\":\"G\"}]}");
        update("remotingJsonSupportSmartMatch=true");
        assertThat(clients.processRequest(ctx, heartbeat).getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(controller.getProducerManager().groupOnline("G")).isTrue();
        assertThat(controller.getProducerManager().findChannel("C")).isSameAs(channel);
    }

    @Test
    public void validateTheSameSubscriptionAsAuthorization() throws Exception {
        AuthConfig auth = new AuthConfig();
        BrokerConfig config = new BrokerConfig();
        config.setEnablePropertyFilter(false);
        init(config, auth);
        DefaultAuthorizationContextBuilder builder = new DefaultAuthorizationContextBuilder(auth.clone());
        ClientManageProcessor clients = new ClientManageProcessor(controller);
        RemotingCommand check = request(RequestCode.CHECK_CLIENT_CONFIG,
            "{\"group\":\"G\",\"subscription_data\":{\"topic\":\"T\",\"expression_type\":\"SQL92\"}}");
        update("remotingJsonSupportSmartMatch=true");
        assertThat(builder.build(ctx, check)).hasSize(2);
        RemotingCommand response = clients.processRequest(ctx, check);
        assertThat(response.getCode()).isEqualTo(ResponseCode.SYSTEM_ERROR);
        assertThat(response.getRemark()).contains("SQL92");
    }

    @Test
    public void reloadUnquotedFieldNamesForBatchAck() throws Exception {
        init(new BrokerConfig(), null);
        AckMessageProcessor processor = controller.getAckMessageProcessor();
        RemotingCommand ack = request(RequestCode.BATCH_ACK_MESSAGE, "{acks:[]}");
        assertThrows(JSONException.class, () -> processor.processRequest(ctx, ack));
        update("remotingJsonAllowUnQuotedFieldNames=true");
        assertThat(processor.processRequest(ctx, ack).getCode()).isEqualTo(ResponseCode.NO_MESSAGE);
        update("remotingJsonAllowUnQuotedFieldNames=false");
        assertThrows(JSONException.class, () -> processor.processRequest(ctx, ack));
    }

    @Test
    public void assignQueuesUsingSnakeCaseRequestMode() throws Exception {
        BrokerConfig config = new BrokerConfig();
        config.setServerLoadBalancerEnable(false);
        init(config, null);
        update("remotingJsonSupportSmartMatch=true");
        String topic = MixAll.LMQ_PREFIX + "T";
        controller.getTopicConfigManager().getTopicConfigTable().put(topic, new TopicConfig(topic));
        QueryAssignmentProcessor processor = controller.getQueryAssignmentProcessor();
        String fields = "{\"topic\":\"" + topic + "\",\"consumer_group\":\"G\",";
        RemotingCommand mode = request(RequestCode.SET_MESSAGE_REQUEST_MODE, fields + "\"mode\":\"POP\"}");
        assertThat(processor.processRequest(ctx, mode).getCode()).isEqualTo(ResponseCode.SUCCESS);
        RemotingCommand query = request(RequestCode.QUERY_ASSIGNMENT, fields + "\"message_model\":\"CLUSTERING\"}");
        RemotingCommand response = processor.processRequest(ctx, query);
        QueryAssignmentResponseBody result = QueryAssignmentResponseBody.decode(
            response.getBody(), QueryAssignmentResponseBody.class);
        assertThat(result.getMessageQueueAssignments()).hasSize(1);
        assertThat(result.getMessageQueueAssignments().iterator().next().getMode()).isEqualTo(MessageRequestMode.POP);
    }

    @Test
    public void removeSnakeCaseLiteSubscription() throws Exception {
        init(new BrokerConfig(), null);
        LiteSubscriptionRegistry registry = mock(LiteSubscriptionRegistry.class);
        LiteSubscriptionCtlProcessor processor = new LiteSubscriptionCtlProcessor(controller, registry);
        update("remotingJsonSupportSmartMatch=true");
        RemotingCommand remove = request(RequestCode.LITE_SUBSCRIPTION_CTL,
            "{\"subscription_set\":[{\"client_id\":\"C\",\"group\":\"G\","
                + "\"topic\":\"T\",\"action\":\"COMPLETE_REMOVE\"}]}");
        assertThat(processor.processRequest(ctx, remove).getCode()).isEqualTo(ResponseCode.SUCCESS);
        verify(registry).removeCompleteSubscription("C");
    }

    @Test
    public void manageSnakeCaseSubscriptionGroups() throws Exception {
        init(new BrokerConfig(), null);
        controller.setBrokerMetricsManager(new BrokerMetricsManager(controller));
        update("remotingJsonSupportSmartMatch=true");
        assertAdminSuccess(RequestCode.UPDATE_AND_CREATE_SUBSCRIPTIONGROUP, "{\"group_name\":\"G1\"}");
        assertAdminSuccess(RequestCode.UPDATE_AND_CREATE_SUBSCRIPTIONGROUP_LIST,
            "{\"group_config_list\":[{\"group_name\":\"G2\"}]}");
        assertThat(controller.getSubscriptionGroupManager().getSubscriptionGroupTable()).containsKeys("G1", "G2");
        assertAdminSuccess(RequestCode.DELETE_SUBSCRIPTION_GROUP_LIST, "{\"group_name_list\":[\"G1\",\"G2\"]}");
        assertThat(controller.getSubscriptionGroupManager().getSubscriptionGroupTable()).doesNotContainKeys("G1", "G2");
    }

    @Test
    public void manageSnakeCaseTopics() throws Exception {
        init(new BrokerConfig(), null);
        controller.setBrokerMetricsManager(new BrokerMetricsManager(controller));
        TimerMessageStore timerStore = mock(TimerMessageStore.class);
        when(controller.getMessageStore().getTimerMessageStore()).thenReturn(timerStore);
        when(timerStore.getTimerMetrics()).thenReturn(mock(TimerMetrics.class));
        update("remotingJsonSupportSmartMatch=true");
        assertAdminSuccess(RequestCode.UPDATE_AND_CREATE_TOPIC_LIST,
            "{\"topic_config_list\":[{\"topic_name\":\"T\"}]}");
        assertThat(controller.getTopicConfigManager().selectTopicConfig("T")).isNotNull();
        assertAdminSuccess(RequestCode.DELETE_TOPIC_IN_BROKER_LIST, "{\"topic_list\":[\"T\"]}");
        assertThat(controller.getTopicConfigManager().selectTopicConfig("T")).isNull();
    }

    @Test
    public void readSnakeCaseStaticTopicMapping() throws Exception {
        BrokerConfig config = new BrokerConfig();
        config.setBrokerName("B");
        init(config, null);
        update("remotingJsonSupportSmartMatch=true");
        RemotingCommand create = request(RequestCode.UPDATE_AND_CREATE_STATIC_TOPIC,
            "{\"topic\":\"T\",\"bname\":\"B\",\"total_queues\":2}");
        create.addExtField("topic", "T");
        create.addExtField("defaultTopic", "TBW102");
        create.addExtField("readQueueNums", "2");
        create.addExtField("writeQueueNums", "2");
        create.addExtField("perm", "6");
        create.addExtField("topicFilterType", "SINGLE_TAG");
        create.addExtField("order", "false");
        assertThat(admin.processRequest(ctx, create).getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(controller.getTopicQueueMappingManager().getTopicQueueMapping("T").getTotalQueues()).isEqualTo(2);
    }

    private void assertAdminSuccess(int code, String body) throws Exception {
        RemotingCommand response = admin.processRequest(ctx, request(code, body));
        assertThat(response.getCode()).as("request %s, %s", code, response.getRemark()).isEqualTo(ResponseCode.SUCCESS);
    }

    private RemotingCommand read(String header) {
        byte[] bytes = header.getBytes(StandardCharsets.UTF_8);
        channel.writeInbound(Unpooled.buffer().writeInt(4 + bytes.length).writeInt(bytes.length).writeBytes(bytes));
        return channel.readInbound();
    }

    private RemotingCommand decode(byte[] bytes) {
        return RemotingSerializable.decode(bytes, RemotingCommand.class, controller.getRemotingJsonConfig());
    }

    private void update(String properties) throws Exception {
        RemotingCommand request = request(RequestCode.UPDATE_BROKER_CONFIG, properties);
        assertThat(admin.processRequest(ctx, request).getCode()).isEqualTo(ResponseCode.SUCCESS);
    }

    private RemotingCommand request(int code, String body) {
        RemotingCommand request = RemotingCommand.createRequestCommand(code, null);
        request.setBody(body.getBytes(StandardCharsets.UTF_8));
        return request;
    }
}
