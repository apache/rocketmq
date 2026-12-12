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

import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.BrokerPathConfigHelper;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.stats.Stats;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.slf4j.LoggerFactory;

public class EmbeddedBrokerCheck {
    public static void main(String[] args) {
        try {
            check(args);
        } catch (Throwable failure) {
            failure.printStackTrace();
            System.exit(1);
        }
        System.exit(0);
    }

    private static void check(String[] args) throws Exception {
        Path home = Paths.get(args[1]).toAbsolutePath();
        System.setProperty("user.home", home.toString());
        System.setProperty(MixAll.ROCKETMQ_HOME_PROPERTY, home.toString());
        System.setProperty("rocketmq.log.root", home.resolve("sdk").toString());
        BrokerConfig config = new BrokerConfig();
        config.setBrokerName("embedded-check");
        config.setBrokerIP1("127.0.0.1");
        config.setBrokerIP2("127.0.0.1");
        config.setNamesrvAddr(args[0]);
        BrokerPathConfigHelper.setBrokerConfigPath(home.resolve("broker.properties").toString());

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
            if (!broker.initialize()) {
                throw new AssertionError("Broker failed to initialize");
            }
            broker.start();
            Properties update = new Properties();
            update.setProperty("brokerPermission", "4");
            broker.getConfiguration().update(update);
            update.setProperty("brokerPermission", "6");
            broker.getConfiguration().update(update);
            broker.getBrokerStatsManager().incTopicPutNums("embedded-stats");
            broker.getBrokerStatsManager().getStatsItem(Stats.TOPIC_PUT_NUMS, "embedded-stats").printAtMinutes();
            roundTrip(args[0]);
        } finally {
            broker.shutdown();
        }

        try (Socket probe = new Socket()) {
            probe.connect(new InetSocketAddress("127.0.0.1", netty.getListenPort()), 1000);
            throw new AssertionError("Broker port still accepts connections after shutdown");
        } catch (ConnectException expected) {
            // The embedded Broker has released its listener.
        }

        String host = read(home.resolve("host.log"));
        String sdk = read(home.resolve("sdk/rocketmq_client.log"));
        checkRoute(host, sdk, "host-only-embedded");
        checkRoute(host, sdk, "Replace, key: brokerPermission, value: 4 -> 6");
        checkRoute(host, sdk, "[embedded-stats] Stats In One Minute");
        checkRoute(sdk, host, "the producer [EmbeddedCheckProducer] start OK");
        checkRoute(sdk, host, "the consumer [EmbeddedCheckConsumer] start OK");
        System.out.println("PASS embedded Broker startup, SEND_OK/FOUND, shutdown and logging isolation");
    }

    private static void roundTrip(String namesrv) throws Exception {
        LoggerFactory.getLogger("RocketmqClient").info("host-only-embedded");
        DefaultMQProducer producer = new DefaultMQProducer("EmbeddedCheckProducer");
        DefaultMQPullConsumer consumer = new DefaultMQPullConsumer("EmbeddedCheckConsumer");
        producer.setNamesrvAddr(namesrv);
        consumer.setNamesrvAddr(namesrv);
        producer.setVipChannelEnabled(false);
        consumer.setVipChannelEnabled(false);
        String topic = "EmbeddedCheckTopic";
        byte[] payload = "embedded payload".getBytes(StandardCharsets.UTF_8);
        try {
            producer.start();
            consumer.start();
            long registrationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (true) {
                try {
                    producer.createTopic("TBW102", topic, 1, Collections.emptyMap());
                    break;
                } catch (MQClientException e) {
                    if (System.nanoTime() >= registrationDeadline) {
                        throw e;
                    }
                    Thread.sleep(250);
                }
            }
            SendResult sent = producer.send(new Message(topic, "tag", "embedded-key", payload));
            if (sent.getSendStatus() != SendStatus.SEND_OK) {
                throw new AssertionError(sent);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            do {
                PullResult pulled = consumer.pull(sent.getMessageQueue(), "*", sent.getQueueOffset(), 1);
                if (pulled.getPullStatus() == PullStatus.FOUND) {
                    MessageExt message = pulled.getMsgFoundList().get(0);
                    if (!Arrays.equals(payload, message.getBody()) || !"embedded-key".equals(message.getKeys())
                        || !topic.equals(message.getTopic()) || sent.getQueueOffset() != message.getQueueOffset()) {
                        throw new AssertionError("Unexpected message: " + message);
                    }
                    return;
                }
                Thread.sleep(100);
            } while (System.nanoTime() < deadline);
            throw new AssertionError("Message not found");
        } finally {
            consumer.shutdown();
            producer.shutdown();
        }
    }

    private static String read(Path path) throws Exception {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }

    private static void checkRoute(String expected, String other, String marker) {
        if (!expected.contains(marker) || other.contains(marker)) {
            throw new AssertionError("Unexpected log routing for " + marker);
        }
    }
}
