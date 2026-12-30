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
package org.apache.rocketmq.remoting;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.rocketmq.common.annotation.Sensitive;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

public class ConfigurationTest {

    @Test
    public void testGetAllConfigsSnapshotRefreshesAndCopiesProperties() {
        TestConfig testConfig = new TestConfig();
        Configuration configuration = new Configuration(mock(Logger.class), testConfig);
        testConfig.customPath = "C:\\rocketmq\\store";

        Properties snapshot = configuration.getAllConfigsSnapshot();

        assertEquals("C:\\rocketmq\\store", snapshot.getProperty("customPath"));
        assertNotSame(configuration.getAllConfigs(), snapshot);
        snapshot.remove("customPath");
        assertEquals("C:\\rocketmq\\store", configuration.getAllConfigs().getProperty("customPath"));
    }

    @Test
    public void testSanitizedConfigUnavailableWithoutSnapshot() {
        Configuration configuration = spy(new Configuration(mock(Logger.class), new TestConfig()));
        doReturn(null).when(configuration).getAllConfigsSnapshot();
        assertNull(configuration.getSanitizedConfigsFormatString());
    }

    @Test
    public void testSanitizeOnlyQuerySnapshot() throws Exception {
        Path store = Files.createTempFile("configuration", ".properties");
        try {
            Configuration configuration = new Configuration(mock(Logger.class), store.toString(), new TestConfig());
            Properties properties = new Properties();
            for (String key : new String[] {"db.PASS_word", "SECRET", "credentialId", "access.key",
                "private-Key", "api_key", "toKEN", "initAuthenticationUser", "innerClientAuthenticationCredentials",
                "objectStoreAccessKey", "objectStoreSecretKey", "metricsGrpcExporterHeader", "socksProxyConfig"}) {
                properties.setProperty(key, "hidden-test-value");
            }
            properties.setProperty("messageKey", "visible");
            configuration.registerConfig(properties);
            configuration.persist();
            byte[] persisted = Files.readAllBytes(store);
            Properties snapshot = configuration.getAllConfigsSnapshot();
            assertEquals("customPath=initial\nmessageKey=visible\n", configuration.getSanitizedConfigsFormatString());
            assertEquals(snapshot, configuration.getAllConfigs());
            assertEquals("hidden-test-value", snapshot.getProperty("customField"));
            assertEquals("inherited-test-value", snapshot.getProperty("inheritedField"));
            org.junit.Assert.assertArrayEquals(persisted, Files.readAllBytes(store));
        } finally {
            Files.deleteIfExists(store);
            Files.deleteIfExists(store.resolveSibling(store.getFileName() + ".bak"));
        }
    }

    private static class BaseConfig {
        @Sensitive
        private String inheritedField = "inherited-test-value";
    }

    private static class TestConfig extends BaseConfig {
        @Sensitive
        private String customField = "hidden-test-value";
        private String customPath = "initial";
    }
}
