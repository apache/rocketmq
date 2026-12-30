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
package org.apache.rocketmq.broker.auth.pipeline;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.function.Supplier;
import org.apache.rocketmq.auth.authentication.context.AuthenticationContext;
import org.apache.rocketmq.auth.authentication.context.DefaultAuthenticationContext;
import org.apache.rocketmq.auth.authentication.exception.AuthenticationException;
import org.apache.rocketmq.auth.authentication.strategy.AuthenticationStrategy;
import org.apache.rocketmq.auth.authorization.exception.AuthorizationException;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ProducerManager;
import org.apache.rocketmq.broker.transaction.TransactionCheckSender;
import org.apache.rocketmq.common.AbortProcessException;
import org.apache.rocketmq.common.action.Action;
import org.apache.rocketmq.remoting.netty.AttributeKeys;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AuthenticationPipelineTest {
    public static class TestAuthenticationStrategy implements AuthenticationStrategy {
        public TestAuthenticationStrategy(AuthConfig config, Supplier<?> metadataService) {
        }

        @Override
        public void evaluate(AuthenticationContext context) {
            String username = ((DefaultAuthenticationContext) context).getUsername();
            if ("invalid".equals(username)) {
                throw new AuthenticationException("invalid");
            }
        }
    }

    @Test
    public void checkUsesLatestAuthenticatedIdentityAcrossGroupsAndTopics() throws Exception {
        AuthConfig config = new AuthConfig();
        config.setConfigName("broker-check-principal");
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthenticationStrategy(TestAuthenticationStrategy.class.getName());
        config.setAuthenticationWhitelist(String.valueOf(RequestCode.GET_BROKER_CONFIG));
        EmbeddedChannel channel = new EmbeddedChannel();
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.channel()).thenReturn(channel);
        AuthenticationPipeline pipeline = new AuthenticationPipeline(config) {
            @Override
            protected AuthenticationContext newContext(ChannelHandlerContext context, RemotingCommand request) {
                DefaultAuthenticationContext result = new DefaultAuthenticationContext();
                result.setUsername(request.getRemark());
                result.setRpcCode(String.valueOf(request.getCode()));
                return result;
            }
        };
        RemotingCommand heartbeat = RemotingCommand.createRequestCommand(RequestCode.HEART_BEAT, null);
        heartbeat.setRemark("publisher");
        pipeline.execute(ctx, heartbeat);
        heartbeat.setRemark("invalid");
        assertThrows(AbortProcessException.class, () -> pipeline.execute(ctx, heartbeat));
        RemotingCommand whitelisted = RemotingCommand.createRequestCommand(RequestCode.GET_BROKER_CONFIG, null);
        whitelisted.setRemark("ignored");
        pipeline.execute(ctx, whitelisted);
        assertThat(channel.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL).get().username).isEqualTo("publisher");

        ProducerManager manager = new ProducerManager();
        ClientChannelInfo info = new ClientChannelInfo(channel, "client", LanguageCode.JAVA, 0);
        manager.registerProducer("one", info);
        manager.registerProducer("two", info);
        boolean sent = TransactionCheckSender.send(manager, "one", "orders", config, (candidate, context) -> {
            assertThat(context.getSubjectKey()).isEqualTo("User:publisher");
            assertThat(context.getResourceKey()).isEqualTo("Topic:orders");
            assertThat(context.getActions()).containsExactly(Action.PUB);
            assertThat(context.getRpcCode()).isEqualTo(String.valueOf(RequestCode.CHECK_TRANSACTION_STATE));
        }, selected -> assertThat(selected).isSameAs(channel));
        assertThat(sent).isTrue();
        heartbeat.setRemark("refreshed");
        pipeline.execute(ctx, heartbeat);
        sent = TransactionCheckSender.send(manager, "two", "payments", config, (candidate, context) -> {
            assertThat(context.getSubjectKey()).isEqualTo("User:refreshed");
            assertThat(context.getResourceKey()).isEqualTo("Topic:payments");
            throw new AuthorizationException("denied");
        }, selected -> fail("unauthorized producer selected"));
        assertThat(sent).isFalse();
        sent = TransactionCheckSender.send(manager, "one", "orders", config,
            (candidate, context) -> candidate.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL)
                .set(new AttributeKeys.AuthenticatedPrincipal("changed", config.getConfigName())),
            selected -> fail("identity changed before send"));
        assertThat(sent).isFalse();
        sent = TransactionCheckSender.send(manager, "one", "orders", config,
            (candidate, context) -> manager.unregisterProducer("one", info),
            selected -> fail("producer unregistered before send"));
        assertThat(sent).isFalse();
    }
}
