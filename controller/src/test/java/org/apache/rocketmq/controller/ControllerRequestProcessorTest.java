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

package org.apache.rocketmq.controller;

import org.apache.rocketmq.common.ControllerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.controller.processor.ControllerRequestProcessor;
import org.apache.rocketmq.remoting.Configuration;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ControllerRequestProcessorTest {

    private ControllerRequestProcessor controllerRequestProcessor;

    @Before
    public void init() throws Exception {
        controllerRequestProcessor = new ControllerRequestProcessor(new ControllerManager(new ControllerConfig(), new NettyServerConfig(), new NettyClientConfig()));
    }

    @Test
    public void testGetConfigFailsWithoutSnapshot() throws Exception {
        ControllerManager manager = mock(ControllerManager.class);
        when(manager.getControllerConfig()).thenReturn(new ControllerConfig());
        Configuration configuration = mock(Configuration.class);
        when(manager.getConfiguration()).thenReturn(configuration);
        RemotingCommand response = new ControllerRequestProcessor(manager).processRequest(null,
            RemotingCommand.createRequestCommand(RequestCode.GET_CONTROLLER_CONFIG, null));
        assertThat(response.getCode()).isEqualTo(ResponseCode.SYSTEM_ERROR);
        assertThat(response.getBody()).isNull();
        verify(configuration, never()).getAllConfigsFormatString();
    }

    @Test
    public void testGetConfigSanitizesResponse() throws Exception {
        ControllerManager manager = new ControllerManager(new ControllerConfig(), new NettyServerConfig(), new NettyClientConfig());
        Properties properties = new Properties();
        properties.setProperty("metricsGrpcExporterHeader", "sensitive-test-value");
        properties.setProperty("ordinarySetting", "public-test-value");
        manager.getConfiguration().registerConfig(properties);
        RemotingCommand response = new ControllerRequestProcessor(manager).processRequest(null,
            RemotingCommand.createRequestCommand(RequestCode.GET_CONTROLLER_CONFIG, null));
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(new String(response.getBody(), StandardCharsets.UTF_8))
            .contains("ordinarySetting=public-test-value").doesNotContain("metricsGrpcExporterHeader", "sensitive-test-value");
    }

    @Test
    public void testProcessRequest_UpdateConfigPath() throws Exception {
        final RemotingCommand updateConfigRequest = RemotingCommand.createRequestCommand(RequestCode.UPDATE_CONTROLLER_CONFIG, null);
        Properties properties = new Properties();

        // Update allowed value
        properties.setProperty("notifyBrokerRoleChanged", "true");
        updateConfigRequest.setBody(MixAll.properties2String(properties).getBytes(StandardCharsets.UTF_8));

        RemotingCommand response = controllerRequestProcessor.processRequest(null, updateConfigRequest);

        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);

        // Update disallowed value
        properties.clear();
        properties.setProperty("configStorePath", "test/path");
        updateConfigRequest.setBody(MixAll.properties2String(properties).getBytes(StandardCharsets.UTF_8));

        response = controllerRequestProcessor.processRequest(null, updateConfigRequest);

        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.NO_PERMISSION);
        assertThat(response.getRemark()).contains("Can not update config in black list.");

        // Update disallowed value
        properties.clear();
        properties.setProperty("rocketmqHome", "test/path");
        updateConfigRequest.setBody(MixAll.properties2String(properties).getBytes(StandardCharsets.UTF_8));

        response = controllerRequestProcessor.processRequest(null, updateConfigRequest);

        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.NO_PERMISSION);
        assertThat(response.getRemark()).contains("Can not update config in black list.");

        // Update disallowed value
        properties.clear();
        properties.setProperty("configBlackList", "test;path");
        updateConfigRequest.setBody(MixAll.properties2String(properties).getBytes(StandardCharsets.UTF_8));

        response = controllerRequestProcessor.processRequest(null, updateConfigRequest);

        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.NO_PERMISSION);
        assertThat(response.getRemark()).contains("Can not update config in black list.");
    }
}
