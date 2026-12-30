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
package org.apache.rocketmq.container;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.remoting.Configuration;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BrokerContainerProcessorConfigSanitizeTest {

    private final Configuration configuration = spy(new Configuration(mock(Logger.class)));

    private RemotingCommand query() throws Exception {
        BrokerContainer controller = mock(BrokerContainer.class);
        when(controller.getBrokerContainerConfig()).thenReturn(new BrokerContainerConfig());
        when(controller.getConfiguration()).thenReturn(configuration);
        return new BrokerContainerProcessor(controller).processRequest(mock(ChannelHandlerContext.class),
            RemotingCommand.createRequestCommand(RequestCode.GET_BROKER_CONFIG, null));
    }

    @Test
    public void rejectsCredentialChangesBeforeUpdatingContainerProperties() throws Exception {
        BrokerContainer container = mock(BrokerContainer.class);
        when(container.getBrokerContainerConfig()).thenReturn(new BrokerContainerConfig());
        when(container.getConfiguration()).thenReturn(configuration);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.channel()).thenReturn(mock(Channel.class));
        BrokerContainerProcessor processor = new BrokerContainerProcessor(container);
        for (String key : new String[] {"initAuthenticationUser", "innerClientAuthenticationCredentials"}) {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.UPDATE_BROKER_CONFIG, null);
            request.setBody(("listenPort=10911\n" + key + "=test-only").getBytes(StandardCharsets.UTF_8));
            assertEquals(ResponseCode.NO_PERMISSION, processor.processRequest(ctx, request).getCode());
        }
        verify(configuration, never()).update(any());
    }

    @Test
    public void testSanitizeRemovesSensitiveKeys() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-a");
        properties.setProperty("initAuthenticationUser", "sensitive-user-config");
        properties.setProperty("innerClientAuthenticationCredentials", "sensitive-client-config");
        properties.setProperty("listenPort", "10911");
        properties.setProperty("objectStoreAccessKey", "sensitive-test-value");
        properties.setProperty("objectStoreSecretKey", "sensitive-test-value");
        properties.setProperty("metricsGrpcExporterHeader", "sensitive-test-value");
        configuration.registerConfig(properties);
        RemotingCommand response = query();
        assertEquals(ResponseCode.SUCCESS, response.getCode());
        String sanitized = new String(response.getBody(), StandardCharsets.UTF_8);

        assertFalse(sanitized.contains("initAuthenticationUser"));
        assertFalse(sanitized.contains("innerClientAuthenticationCredentials"));
        assertFalse(sanitized.contains("sensitive"));
        assertTrue(sanitized.contains("brokerName=broker-a"));
        assertTrue(sanitized.contains("listenPort=10911"));
        assertEquals(properties, configuration.getAllConfigs());
    }

    @Test
    public void testSanitizePreservesConfigValues() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("customPath", "C:\\rocketmq\\store");
        properties.setProperty("label", "\u4e2d\u6587");
        properties.setProperty("regex", "^foo\\d+$");
        configuration.registerConfig(properties);
        String response = new String(query().getBody(), StandardCharsets.UTF_8);
        assertEquals(MixAll.adjustConfigForPlatform(MixAll.properties2String(properties, true)), response);
    }

    @Test
    public void testSanitizeHandlesNullOrEmpty() throws Exception {
        assertEquals(ResponseCode.SUCCESS, query().getCode());
        Properties properties = new Properties();
        properties.setProperty("password", "test-value");
        configuration.registerConfig(properties);
        doReturn(null).when(configuration).getAllConfigsSnapshot();
        RemotingCommand response = query();
        assertEquals(ResponseCode.SYSTEM_ERROR, response.getCode());
        assertNull(response.getBody());
    }
}
