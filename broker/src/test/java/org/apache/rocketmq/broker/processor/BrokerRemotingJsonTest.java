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
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyDecoder;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RemotingSerializable;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.LockBatchResponseBody;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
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
