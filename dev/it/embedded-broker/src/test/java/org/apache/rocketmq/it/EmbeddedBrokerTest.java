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
package org.apache.rocketmq.it;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.stats.Stats;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.Test;

import static org.junit.Assert.assertTrue;

public class EmbeddedBrokerTest {
    @Test
    public void brokerAndSharedLibrariesLogToTheHost() throws Exception {
        Path home = Files.createTempDirectory(Paths.get("target"), "broker-").toAbsolutePath();
        System.setProperty("user.home", home.toString());
        System.setProperty(MixAll.ROCKETMQ_HOME_PROPERTY, home.toString());
        System.setProperty("logback.configurationFile", "logback.xml");

        BrokerConfig config = new BrokerConfig();
        config.setNamesrvAddr(null);
        config.setBrokerIP1("127.0.0.1");
        config.setBrokerIP2("127.0.0.1");
        config.setBrokerConfigPath(home.resolve("broker.properties").toString());
        config.setBrokerPermission(4);

        NettyServerConfig netty = new NettyServerConfig();
        netty.setBindAddress("127.0.0.1");
        netty.setListenPort(0);
        MessageStoreConfig store = new MessageStoreConfig();
        store.setHaListenPort(0);
        store.setStorePathRootDir(home.resolve("store").toString());
        store.setMappedFileSizeCommitLog(4 * 1024 * 1024);
        store.setMappedFileSizeConsumeQueue(6000);
        store.setMaxIndexNum(10000);
        store.setMaxHashSlotNum(10000);

        BrokerController broker = new BrokerController(config, netty, new NettyClientConfig(), store);
        try {
            assertTrue(broker.initialize());
            broker.start();
            Properties update = new Properties();
            update.setProperty("brokerPermission", "6");
            broker.getConfiguration().update(update);
            broker.getBrokerStatsManager().incTopicPutNums("embedded-stats");
            broker.getBrokerStatsManager().getStatsItem(Stats.TOPIC_PUT_NUMS, "embedded-stats").printAtMinutes();
        } finally {
            broker.shutdown();
        }

        String log = new String(Files.readAllBytes(home.resolve("host.log")), StandardCharsets.UTF_8);
        assertTrue(log.contains("Replace, key: brokerPermission, value: 4 -> 6"));
        assertTrue(log.contains("[embedded-stats] Stats In One Minute"));
    }
}
