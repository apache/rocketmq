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

package org.apache.rocketmq.proxy.config;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.heartbeat.HeartbeatData;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.spy;

public class ConfigurationTest {

    private Configuration configuration;

    @Before
    public void init() {
        configuration = spy(new Configuration());
    }

    @Test
    public void testInit() throws Exception {
        configuration.init();

        ProxyConfig loadedProxyConfig = configuration.getProxyConfig();
        assertNotNull(loadedProxyConfig);

        AuthConfig loadedAuthConfig = configuration.getAuthConfig();
        assertNotNull(loadedAuthConfig);
        NettyServerConfig defaults = configuration.createNettyServerConfig(8080);
        assertTrue(defaults.isServerNettyWorkerGroupEnable());
        assertEquals(new NettyServerConfig().getServerSelectorThreads(), defaults.getServerSelectorThreads());
    }

    @Test
    public void testRemotingJsonOptionsFollowConfigReplacement() throws Exception {
        configuration.setProxyConfig(new ProxyConfig());
        configuration.setAuthConfig(new AuthConfig());
        NettyServerConfig server = configuration.createNettyServerConfig(8080);
        AuthConfig auth = configuration.getAuthConfig().clone();
        byte[] data = "{\"client_id\":\"client\"}".getBytes(StandardCharsets.UTF_8);
        for (boolean enabled : new boolean[] {false, true, false}) {
            ProxyConfig replacement = new ProxyConfig();
            replacement.setRemotingJsonSupportSmartMatch(enabled);
            configuration.setProxyConfig(replacement);
            String expected = enabled ? "client" : null;
            assertEquals(expected, HeartbeatData.decode(data, HeartbeatData.class, server.getRemotingJsonConfig()).getClientID());
            assertEquals(expected, HeartbeatData.decode(data, HeartbeatData.class, auth.getRemotingJsonConfig()).getClientID());
        }
    }

    @Test
    public void testClearingProxyConfigResetsRemotingJsonOptions() throws Exception {
        ProxyConfig config = new ProxyConfig();
        config.setRemotingJsonSupportSmartMatch(true);
        config.setRemotingJsonAllowUnQuotedFieldNames(true);
        config.setRemotingJsonBase64StringAsByteArray(true);
        configuration.setProxyConfig(config);
        configuration.setAuthConfig(new AuthConfig());
        NettyServerConfig server = configuration.createNettyServerConfig(8080);
        AuthConfig auth = configuration.getAuthConfig().clone();
        byte[] data = "{\"client_id\":\"client\"}".getBytes(StandardCharsets.UTF_8);
        assertEquals("client", HeartbeatData.decode(data, HeartbeatData.class, server.getRemotingJsonConfig()).getClientID());
        assertEquals("client", HeartbeatData.decode(data, HeartbeatData.class, auth.getRemotingJsonConfig()).getClientID());

        configuration.setProxyConfig(null);
        assertNull(configuration.getProxyConfig());
        assertNull(HeartbeatData.decode(data, HeartbeatData.class, server.getRemotingJsonConfig()).getClientID());
        assertNull(HeartbeatData.decode(data, HeartbeatData.class, auth.getRemotingJsonConfig()).getClientID());
    }

    @Test
    public void testListenerConfigOverridesAndCopies() throws Exception {
        String json = "{\"serverNettyWorkerGroupEnable\":false,\"serverSelectorThreads\":5,"
            + "\"serverChannelMaxIdleTimeSeconds\":37,\"listenPort\":9000,\"proxyMode\":\"cluster\"}";
        Path file = Files.createTempFile("rmq-proxy", ".json");
        String oldPath = System.getProperty(Configuration.CONFIG_PATH_PROPERTY);
        try {
            Files.write(file, json.getBytes(StandardCharsets.UTF_8));
            System.setProperty(Configuration.CONFIG_PATH_PROPERTY, file.toString());
            configuration.init();
        } finally {
            if (oldPath == null) {
                System.clearProperty(Configuration.CONFIG_PATH_PROPERTY);
            } else {
                System.setProperty(Configuration.CONFIG_PATH_PROPERTY, oldPath);
            }
            Files.deleteIfExists(file);
        }
        NettyServerConfig first = configuration.createNettyServerConfig(8080);
        NettyServerConfig second = configuration.createNettyServerConfig(8081);
        first.setServerSelectorThreads(1);
        assertFalse(second.isServerNettyWorkerGroupEnable());
        assertEquals(5, second.getServerSelectorThreads());
        assertEquals(37, second.getServerChannelMaxIdleTimeSeconds());
        assertEquals(8080, first.getListenPort());
        assertEquals(8081, second.getListenPort());

        configuration.loadNettyServerConfig("{\"serverNettyWorkerGroupEnable\":true}");
        assertTrue(configuration.createNettyServerConfig(8080).isServerNettyWorkerGroupEnable());
    }
}
