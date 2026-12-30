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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.auth.authentication.enums.UserType;
import org.apache.rocketmq.auth.authentication.factory.AuthenticationFactory;
import org.apache.rocketmq.auth.authentication.model.User;
import org.apache.rocketmq.auth.authentication.provider.AuthenticationMetadataProvider;
import org.apache.rocketmq.auth.authentication.provider.LocalAuthenticationMetadataProvider;
import org.apache.rocketmq.auth.authorization.enums.Decision;
import org.apache.rocketmq.auth.authorization.enums.PolicyType;
import org.apache.rocketmq.auth.authorization.factory.AuthorizationFactory;
import org.apache.rocketmq.auth.authorization.model.Acl;
import org.apache.rocketmq.auth.authorization.model.Policy;
import org.apache.rocketmq.auth.authorization.model.PolicyEntry;
import org.apache.rocketmq.auth.authorization.model.Resource;
import org.apache.rocketmq.auth.authorization.provider.AuthorizationMetadataProvider;
import org.apache.rocketmq.auth.authorization.provider.LocalAuthorizationMetadataProvider;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.auth.pipeline.AuthenticationPipeline;
import org.apache.rocketmq.broker.auth.pipeline.AuthorizationPipeline;
import org.apache.rocketmq.broker.offset.ConsumerOffsetManager;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.client.ClientConfig;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.action.Action;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyRemotingServer;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CloneGroupOffsetRpcTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testCloneRequiresSourceReadAndBothUpdates() throws Exception {
        Assume.assumeFalse(MixAll.isMac());
        AuthConfig config = new AuthConfig();
        config.setConfigName("clone-offset-" + System.nanoTime());
        config.setAuthConfigPath(folder.getRoot().getAbsolutePath());
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthenticationMetadataProvider(LocalAuthenticationMetadataProvider.class.getName());
        config.setAuthorizationMetadataProvider(LocalAuthorizationMetadataProvider.class.getName());
        AuthenticationMetadataProvider users = AuthenticationFactory.getMetadataProvider(config);
        AuthorizationMetadataProvider acls = AuthorizationFactory.getMetadataProvider(config);

        BrokerController broker = mock(BrokerController.class);
        when(broker.getBrokerConfig()).thenReturn(new BrokerConfig());
        TopicConfigManager topics = mock(TopicConfigManager.class);
        when(broker.getTopicConfigManager()).thenReturn(topics);
        when(topics.selectTopicConfig("topic")).thenReturn(new TopicConfig("topic"));
        ConsumerOffsetManager offsets = new ConsumerOffsetManager(broker);
        when(broker.getConsumerOffsetManager()).thenReturn(offsets);
        offsets.commitOffset("localhost", "source", "topic", 0, 42);
        offsets.commitOffset("localhost", "destination", "topic", 0, 7);

        NettyServerConfig serverConfig = new NettyServerConfig();
        serverConfig.setBindAddress("127.0.0.1");
        NettyRemotingServer server = new NettyRemotingServer(serverConfig);
        server.setRequestPipeline(new AuthorizationPipeline(config).pipe(new AuthenticationPipeline(config)));
        server.registerProcessor(RequestCode.CLONE_GROUP_OFFSET, new AdminBrokerProcessor(broker), null);
        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setVipChannelEnabled(false);
        User user = User.of("clone-test", "dummy-password", UserType.NORMAL);
        AclClientRPCHook hook = new AclClientRPCHook(new SessionCredentials(user.getUsername(), user.getPassword()));
        MQClientAPIImpl client = new MQClientAPIImpl(new NettyClientConfig(), null, hook, clientConfig);
        try {
            users.createUser(user).join();
            server.start();
            client.start();
            String address = "127.0.0.1:" + server.localListenPort();
            List<PolicyEntry> grants = Arrays.asList(
                PolicyEntry.of(Resource.ofGroup("source"), Collections.singletonList(Action.GET), null, Decision.ALLOW),
                PolicyEntry.of(Resource.ofGroup("destination"), Collections.singletonList(Action.UPDATE), null, Decision.ALLOW),
                PolicyEntry.of(Resource.ofTopic("topic"), Collections.singletonList(Action.UPDATE), null, Decision.ALLOW));
            for (PolicyEntry missing : grants) {
                List<PolicyEntry> partial = new ArrayList<>(grants);
                partial.remove(missing);
                acls.updateAcl(Acl.of(user, Policy.of(PolicyType.CUSTOM, partial))).join();
                MQClientException denied = Assert.assertThrows(MQClientException.class,
                    () -> client.cloneGroupOffset(address, "source", "destination", "topic", true, 5000));
                Assert.assertEquals(ResponseCode.NO_PERMISSION, denied.getResponseCode());
                Assert.assertEquals(7, offsets.queryOffset("destination", "topic", 0));
            }
            acls.updateAcl(Acl.of(user, Policy.of(PolicyType.CUSTOM, grants))).join();
            MQClientException blankSource = Assert.assertThrows(MQClientException.class,
                () -> client.cloneGroupOffset(address, " ", "destination", "topic", true, 5000));
            Assert.assertEquals(ResponseCode.NO_PERMISSION, blankSource.getResponseCode());
            Assert.assertEquals("source group is null.", blankSource.getErrorMessage());
            Assert.assertEquals(7, offsets.queryOffset("destination", "topic", 0));

            MQClientException blankDestination = Assert.assertThrows(MQClientException.class,
                () -> client.cloneGroupOffset(address, "source", " ", "topic", true, 5000));
            Assert.assertEquals(ResponseCode.NO_PERMISSION, blankDestination.getResponseCode());
            Assert.assertEquals("destination group is null.", blankDestination.getErrorMessage());
            Assert.assertEquals(-1, offsets.queryOffset(" ", "topic", 0));
            Assert.assertEquals(7, offsets.queryOffset("destination", "topic", 0));

            MQClientException blankTopic = Assert.assertThrows(MQClientException.class,
                () -> client.cloneGroupOffset(address, "source", "destination", " ", true, 5000));
            Assert.assertEquals(ResponseCode.NO_PERMISSION, blankTopic.getResponseCode());
            Assert.assertEquals("topic is null.", blankTopic.getErrorMessage());
            Assert.assertEquals(7, offsets.queryOffset("destination", "topic", 0));

            client.cloneGroupOffset(address, "source", "destination", "topic", true, 5000);
            Assert.assertEquals(42, offsets.queryOffset("destination", "topic", 0));
        } finally {
            client.shutdown();
            server.shutdown();
            acls.shutdown();
            users.shutdown();
        }
    }
}
