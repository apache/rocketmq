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

package org.apache.rocketmq.store;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.logfile.MappedFile;
import org.apache.rocketmq.store.queue.ConsumeQueueInterface;
import org.apache.rocketmq.store.queue.ConsumeQueueStore;
import org.apache.rocketmq.store.queue.CqUnit;
import org.apache.rocketmq.store.queue.ReferredIterator;
import org.apache.rocketmq.store.stats.BrokerStatsManager;
import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.mockito.Mockito;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class ConsumeQueueTest {

    private static final String MSG = "Once, there was a chance for me!";
    private static final byte[] MSG_BODY = MSG.getBytes();

    private static final String TOPIC = "abc";
    private static final int QUEUE_ID = 0;
    private static final String STORE_PATH = System.getProperty("java.io.tmpdir") + File.separator + "unit_test_store";
    private static final int COMMIT_LOG_FILE_SIZE = 1024 * 8;
    private static final int CQ_FILE_SIZE = 10 * 20;
    private static final int CQ_EXT_FILE_SIZE = 10 * (ConsumeQueueExt.CqExtUnit.MIN_EXT_UNIT_SIZE + 64);

    private static SocketAddress bornHost;

    private static SocketAddress storeHost;

    static {
        try {
            storeHost = new InetSocketAddress(InetAddress.getLocalHost(), 8123);
        } catch (UnknownHostException e) {
            e.printStackTrace();
        }
        try {
            bornHost = new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0);
        } catch (UnknownHostException e) {
            e.printStackTrace();
        }
    }

    public MessageExtBrokerInner buildMessage() {
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(TOPIC);
        msg.setTags("TAG1");
        msg.setKeys("Hello");
        msg.setBody(MSG_BODY);
        msg.setKeys(String.valueOf(System.currentTimeMillis()));
        msg.setQueueId(QUEUE_ID);
        msg.setSysFlag(0);
        msg.setBornTimestamp(System.currentTimeMillis());
        msg.setStoreHost(storeHost);
        msg.setBornHost(bornHost);
        for (int i = 0; i < 1; i++) {
            msg.putUserProperty(String.valueOf(i), "imagoodperson" + i);
        }
        msg.setPropertiesString(MessageDecoder.messageProperties2String(msg.getProperties()));

        return msg;
    }

    public MessageExtBrokerInner buildIPv6HostMessage() {
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(TOPIC);
        msg.setTags("TAG1");
        msg.setKeys("Hello");
        msg.setBody(MSG_BODY);
        msg.setMsgId("24084004018081003FAA1DDE2B3F898A00002A9F0000000000000CA0");
        msg.setKeys(String.valueOf(System.currentTimeMillis()));
        msg.setQueueId(QUEUE_ID);
        msg.setSysFlag(0);
        msg.setBornHostV6Flag();
        msg.setStoreHostAddressV6Flag();
        msg.setBornTimestamp(System.currentTimeMillis());
        msg.setBornHost(new InetSocketAddress("1050:0000:0000:0000:0005:0600:300c:326b", 123));
        msg.setStoreHost(new InetSocketAddress("::1", 124));
        for (int i = 0; i < 1; i++) {
            msg.putUserProperty(String.valueOf(i), "imagoodperson" + i);
        }
        msg.setPropertiesString(MessageDecoder.messageProperties2String(msg.getProperties()));

        return msg;
    }

    public MessageStoreConfig buildStoreConfig(int commitLogFileSize, int cqFileSize,
        boolean enableCqExt, int cqExtFileSize) {
        MessageStoreConfig messageStoreConfig = new MessageStoreConfig();
        messageStoreConfig.setMappedFileSizeCommitLog(commitLogFileSize);
        messageStoreConfig.setMappedFileSizeConsumeQueue(cqFileSize);
        messageStoreConfig.setMappedFileSizeConsumeQueueExt(cqExtFileSize);
        messageStoreConfig.setMessageIndexEnable(false);
        messageStoreConfig.setEnableConsumeQueueExt(enableCqExt);
        messageStoreConfig.setHaListenPort(0);
        messageStoreConfig.setStorePathRootDir(STORE_PATH);
        messageStoreConfig.setStorePathCommitLog(STORE_PATH + File.separator + "commitlog");

        return messageStoreConfig;
    }

    protected DefaultMessageStore gen() throws Exception {
        MessageStoreConfig messageStoreConfig = buildStoreConfig(
                COMMIT_LOG_FILE_SIZE, CQ_FILE_SIZE, true, CQ_EXT_FILE_SIZE
        );

        BrokerConfig brokerConfig = new BrokerConfig();

        DefaultMessageStore master = new DefaultMessageStore(
            messageStoreConfig,
            new BrokerStatsManager(brokerConfig.getBrokerClusterName(), brokerConfig.isEnableDetailStat()),
            new MessageArrivingListener() {
                @Override
                public void arriving(String topic, int queueId, long logicOffset, long tagsCode,
                    long msgStoreTime, byte[] filterBitMap, Map<String, String> properties) {
                }
            }
            , brokerConfig, new ConcurrentHashMap<>());

        assertThat(master.load()).isTrue();

        master.start();

        return master;
    }

    protected DefaultMessageStore genForMultiQueue() throws Exception {
        MessageStoreConfig messageStoreConfig = buildStoreConfig(
                COMMIT_LOG_FILE_SIZE, CQ_FILE_SIZE, true, CQ_EXT_FILE_SIZE
        );

        messageStoreConfig.setEnableLmq(true);
        messageStoreConfig.setEnableMultiDispatch(true);

        BrokerConfig brokerConfig = new BrokerConfig();

        DefaultMessageStore master = new DefaultMessageStore(
            messageStoreConfig,
            new BrokerStatsManager(brokerConfig.getBrokerClusterName(), brokerConfig.isEnableDetailStat()),
            new MessageArrivingListener() {
                @Override
                public void arriving(String topic, int queueId, long logicOffset, long tagsCode,
                    long msgStoreTime, byte[] filterBitMap, Map<String, String> properties) {
                }
            }
            , brokerConfig, new ConcurrentHashMap<>());

        assertThat(master.load()).isTrue();

        master.start();

        return master;
    }

    protected void putMsg(DefaultMessageStore master) {
        long totalMsgs = 200;

        for (long i = 0; i < totalMsgs; i++) {
            if (i < totalMsgs / 2) {
                master.putMessage(buildMessage());
            } else {
                master.putMessage(buildIPv6HostMessage());
            }
        }
    }

    protected void putMsgMultiQueue(DefaultMessageStore master) {
        for (long i = 0; i < 1; i++) {
            master.putMessage(buildMessageMultiQueue());
        }
    }

    private MessageExtBrokerInner buildMessageMultiQueue() {
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(TOPIC);
        msg.setTags("TAG1");
        msg.setKeys("Hello");
        msg.setBody(MSG_BODY);
        msg.setKeys(String.valueOf(System.currentTimeMillis()));
        msg.setQueueId(QUEUE_ID);
        msg.setSysFlag(0);
        msg.setBornTimestamp(System.currentTimeMillis());
        msg.setStoreHost(storeHost);
        msg.setBornHost(bornHost);
        for (int i = 0; i < 1; i++) {
            MessageAccessor.putProperty(msg, MessageConst.PROPERTY_INNER_MULTI_DISPATCH, "%LMQ%123,%LMQ%456");
            msg.putUserProperty(String.valueOf(i), "imagoodperson" + i);
        }
        msg.setPropertiesString(MessageDecoder.messageProperties2String(msg.getProperties()));

        return msg;
    }

    protected void deleteDirectory(String rootPath) {
        File file = new File(rootPath);
        deleteFile(file);
    }

    protected void deleteFile(File file) {
        File[] subFiles = file.listFiles();
        if (subFiles != null) {
            for (File sub : subFiles) {
                deleteFile(sub);
            }
        }

        file.delete();
    }

    @Test
    public void testPutMessagePositionInfo_buildCQRepeatedly() throws Exception {
        DefaultMessageStore messageStore = null;
        try {

            messageStore = gen();

            int totalMessages = 10;

            for (int i = 0; i < totalMessages; i++) {
                putMsg(messageStore);
            }


            // Wait consume queue build finish.
            final MessageStore store = messageStore;
            Awaitility.with().pollInterval(100, TimeUnit.MILLISECONDS).await().timeout(1, TimeUnit.MINUTES).until(() -> {
                return store.dispatchBehindBytes() == 0;
            });

            ConsumeQueueInterface cq = messageStore.getConsumeQueueTable().get(TOPIC).get(QUEUE_ID);
            Method method = cq.getClass().getDeclaredMethod("putMessagePositionInfo", long.class, int.class, long.class, long.class);

            assertThat(method).isNotNull();

            method.setAccessible(true);

            SelectMappedBufferResult result = messageStore.getCommitLog().getData(0);
            assertThat(result != null).isTrue();

            DispatchRequest dispatchRequest = messageStore.getCommitLog().checkMessageAndReturnSize(result.getByteBuffer(), false, false);

            assertThat(cq).isNotNull();

            Object dispatchResult = method.invoke(cq, dispatchRequest.getCommitLogOffset(),
                dispatchRequest.getMsgSize(), dispatchRequest.getTagsCode(), dispatchRequest.getConsumeQueueOffset());

            assertThat(Boolean.parseBoolean(dispatchResult.toString())).isTrue();

        } finally {
            if (messageStore != null) {
                messageStore.shutdown();
                messageStore.destroy();
            }
            deleteDirectory(STORE_PATH);
        }

    }

    @Test
    public void testPutMessagePositionInfoWrapper_MultiQueue() throws Exception {
        Assume.assumeTrue(!MixAll.isWindows() && !MixAll.isMac());
        DefaultMessageStore messageStore = null;
        try {
            messageStore = genForMultiQueue();

            int totalMessages = 10;

            for (int i = 0; i < totalMessages; i++) {
                putMsgMultiQueue(messageStore);
            }

            // Wait consume queue build finish.
            final MessageStore store = messageStore;
            Awaitility.with().pollInterval(100, TimeUnit.MILLISECONDS).await().timeout(1, TimeUnit.MINUTES).until(() -> {
                return store.dispatchBehindBytes() == 0;
            });

            ConsumeQueueInterface cq = messageStore.getConsumeQueueTable().get(TOPIC).get(QUEUE_ID);
            Method method = ((ConsumeQueue) cq).getClass().getDeclaredMethod("putMessagePositionInfoWrapper", DispatchRequest.class);

            assertThat(method).isNotNull();

            method.setAccessible(true);

            SelectMappedBufferResult result = messageStore.getCommitLog().getData(0);
            assertThat(result != null).isTrue();

            DispatchRequest dispatchRequest = messageStore.getCommitLog().checkMessageAndReturnSize(result.getByteBuffer(), false, false);

            assertThat(cq).isNotNull();

            Object dispatchResult = method.invoke(cq, dispatchRequest);

            ConsumeQueueInterface lmqCq1 = messageStore.getConsumeQueueTable().get("%LMQ%123").get(0);

            ConsumeQueueInterface lmqCq2 = messageStore.getConsumeQueueTable().get("%LMQ%456").get(0);

            assertThat(lmqCq1).isNotNull();

            assertThat(lmqCq2).isNotNull();

        } finally {
            if (messageStore != null) {
                messageStore.shutdown();
                messageStore.destroy();
            }
            deleteDirectory(STORE_PATH);
        }

    }

    @Test
    public void testPutMessagePositionInfoMultiQueue() throws Exception {
        DefaultMessageStore messageStore = null;
        try {

            messageStore = genForMultiQueue();

            int totalMessages = 10;

            for (int i = 0; i < totalMessages; i++) {
                putMsgMultiQueue(messageStore);
            }

            // Wait consume queue build finish.
            final MessageStore store = messageStore;
            Awaitility.with().pollInterval(100, TimeUnit.MILLISECONDS).await().timeout(1, TimeUnit.MINUTES).until(() -> {
                return store.dispatchBehindBytes() == 0;
            });

            ConsumeQueueInterface cq = messageStore.getConsumeQueueTable().get(TOPIC).get(QUEUE_ID);

            ConsumeQueueInterface lmqCq1 = messageStore.getConsumeQueueTable().get("%LMQ%123").get(0);

            ConsumeQueueInterface lmqCq2 = messageStore.getConsumeQueueTable().get("%LMQ%456").get(0);

            assertThat(cq).isNotNull();

            assertThat(lmqCq1).isNotNull();

            assertThat(lmqCq2).isNotNull();

        } finally {
            if (messageStore != null) {
                messageStore.shutdown();
                messageStore.destroy();
            }
            deleteDirectory(STORE_PATH);
        }
    }

    @Test
    public void testConsumeQueueWithExtendData() {
        DefaultMessageStore master = null;
        try {
            master = gen();
        } catch (Exception e) {
            e.printStackTrace();
            assertThat(Boolean.FALSE).isTrue();
        }

        master.getDispatcherList().addFirst(new CommitLogDispatcher() {

            @Override
            public void dispatch(DispatchRequest request) {
                runCount++;
            }

            private int runCount = 0;
        });

        try {

            putMsg(master);
            final DefaultMessageStore master1 = master;
            ConsumeQueueInterface cq = await().atMost(3, SECONDS).until(() -> {
                ConcurrentMap<Integer, ConsumeQueueInterface> map = master1.getConsumeQueueTable().get(TOPIC);
                if (map == null) {
                    return null;
                }
                ConsumeQueueInterface anInterface = map.get(QUEUE_ID);
                return anInterface;
            }, item -> null != item);

            assertThat(cq).isNotNull();

            ReferredIterator<CqUnit> bufferResult = cq.iterateFrom(0);

            assertThat(bufferResult).isNotNull();

            Assert.assertTrue(bufferResult.hasNext());

            try {
                while (bufferResult.hasNext()) {
                    CqUnit cqUnit = bufferResult.next();
                    Assert.assertNotNull(cqUnit);
                    long phyOffset = cqUnit.getPos();
                    int size = cqUnit.getSize();
                    long tagsCode = cqUnit.getTagsCode();

                    assertThat(phyOffset).isGreaterThanOrEqualTo(0);
                    assertThat(size).isGreaterThan(0);
                    assertThat(tagsCode).isGreaterThan(0);

                    ConsumeQueueExt.CqExtUnit cqExtUnit = cqUnit.getCqExtUnit();
                    assertThat(cqExtUnit).isNotNull();
                    assertThat(tagsCode).isEqualTo(cqExtUnit.getTagsCode());
                    assertThat(cqExtUnit.getSize()).isGreaterThan((short) 0);
                    assertThat(cqExtUnit.getMsgStoreTime()).isGreaterThan(0);
                    assertThat(cqExtUnit.getTagsCode()).isGreaterThan(0);
                }

            } finally {
                bufferResult.release();
            }

        } finally {
            master.shutdown();
            master.destroy();
            UtilAll.deleteFile(new File(STORE_PATH));
        }
    }

    @Test
    public void testCorrectMinOffset() {
        String topic = "T1";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "test_correct_min_offset");
        tmpDir.deleteOnExit();
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
            storeConfig.getMappedFileSizeConsumeQueue(), messageStore);

        int max = 10000;
        int messageSize = 100;
        for (int i = 0; i < max; ++i) {
            DispatchRequest dispatchRequest = new DispatchRequest(topic, queueId, messageSize * i, messageSize, 0, 0, i, null, null, 0, 0, null);
            consumeQueue.putMessagePositionInfoWrapper(dispatchRequest);
        }

        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(0L);
        Assert.assertEquals(0, consumeQueue.getMinOffsetInQueue());

        consumeQueue.setMinLogicOffset(100);
        consumeQueue.correctMinOffset(2000);
        Assert.assertEquals(20, consumeQueue.getMinOffsetInQueue());

        consumeQueue.setMinLogicOffset((max - 1) * ConsumeQueue.CQ_STORE_UNIT_SIZE);
        consumeQueue.correctMinOffset(max * messageSize);
        Assert.assertEquals(max * ConsumeQueue.CQ_STORE_UNIT_SIZE, consumeQueue.getMinLogicOffset());

        consumeQueue.setMinLogicOffset(max * ConsumeQueue.CQ_STORE_UNIT_SIZE);
        consumeQueue.correctMinOffset(max * messageSize);
        Assert.assertEquals(max * ConsumeQueue.CQ_STORE_UNIT_SIZE, consumeQueue.getMinLogicOffset());
        consumeQueue.destroy();
    }

    @Test
    public void testFillBankThenCorrectMinOffset() throws IOException {
        String topic = "T1";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "testFillBankThenCorrectMinOffset");
        FileUtils.deleteDirectory(tmpDir);
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        {
            ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
                storeConfig.getMappedFileSizeConsumeQueue(), messageStore);
            Assert.assertTrue(consumeQueue.load());
            consumeQueue.recover();
            consumeQueue.initializeWithOffset(100, 100);
            Assert.assertEquals(100, consumeQueue.getMinOffsetInQueue());
            Assert.assertEquals(100, consumeQueue.getMaxOffsetInQueue());
        }

        {
            ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
                storeConfig.getMappedFileSizeConsumeQueue(), messageStore);
            Assert.assertTrue(consumeQueue.load());
            consumeQueue.recover();
            consumeQueue.correctMinOffset(1L);
            Assert.assertEquals(100, consumeQueue.getMinOffsetInQueue());
            Assert.assertEquals(100, consumeQueue.getMaxOffsetInQueue());
        }

//        {
//            ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
//                storeConfig.getMappedFileSizeConsumeQueue(), messageStore);
//            Assert.assertTrue(consumeQueue.load());
//            consumeQueue.recover();
//            consumeQueue.correctMinOffset(0L);
//            Assert.assertEquals(100, consumeQueue.getMinOffsetInQueue());
//            Assert.assertEquals(100, consumeQueue.getMaxOffsetInQueue());
//        }

        ConsumeQueue consumeQueue0 = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
            storeConfig.getMappedFileSizeConsumeQueue(), messageStore);
        consumeQueue0.destroy();
    }

    @Test
    public void correctMinOffsetWithReadAheadOptimizationTest() throws IOException {
        Assume.assumeTrue(!MixAll.isWindows() && !MixAll.isMac());
        String topic = "ReadAheadOptimizationTestTopic";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "correctMinOffsetWithReadAheadOptimizationTest");
        FileUtils.deleteDirectory(tmpDir);
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setCorrectMinOffsetMadviseEnable(true);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
            storeConfig.getMappedFileSizeConsumeQueue(), messageStore);

        // Write 5000 messages to create a substantial CQ file for binary search
        int messageCount = 5000;
        int messageSize = 100;
        for (int i = 0; i < messageCount; i++) {
            DispatchRequest dispatchRequest = new DispatchRequest(
                topic, queueId, messageSize * i, messageSize, 0, 0, i, null, null, 0, 0, null);
            consumeQueue.putMessagePositionInfoWrapper(dispatchRequest);
        }

        // Test 1: correctMinOffset should work correctly with madvise optimization
        // Set min offset to 0 and correct with minCommitLogOffset = 0
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(0L);
        Assert.assertEquals(0, consumeQueue.getMinOffsetInQueue());

        // Test 2: Correct with a mid-range offset to trigger binary search
        // This will exercise the madvise(MADV_RANDOM) -> binary search -> madvise(MADV_NORMAL) path
        int targetOffset = 2500;
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(targetOffset * messageSize);
        Assert.assertEquals(targetOffset, consumeQueue.getMinOffsetInQueue());

        // Test 3: Correct with a high offset near the end
        int highOffset = 4500;
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(highOffset * messageSize);
        Assert.assertEquals(highOffset, consumeQueue.getMinOffsetInQueue());

        // Test 4: Correct with exact match offset
        int exactOffset = 1234;
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(exactOffset * messageSize);
        Assert.assertEquals(exactOffset, consumeQueue.getMinOffsetInQueue());

        // Test 5: Correct with offset beyond all messages (should point to end)
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(messageCount * messageSize);
        Assert.assertEquals(messageCount * ConsumeQueue.CQ_STORE_UNIT_SIZE, consumeQueue.getMinLogicOffset());

        // Test 6: Multiple sequential corrections to verify madvise restore works properly
        for (int i = 0; i < 5; i++) {
            int testOffset = 1000 * (i + 1);
            consumeQueue.setMinLogicOffset(0L);
            consumeQueue.correctMinOffset(testOffset * messageSize);
            Assert.assertEquals(testOffset, consumeQueue.getMinOffsetInQueue());
        }

        consumeQueue.destroy();
        FileUtils.deleteDirectory(tmpDir);
    }

    @Test
    public void correctMinOffsetWithSmallDatasetReadAheadOptimizationTest() throws IOException {
        Assume.assumeTrue(!MixAll.isWindows() && !MixAll.isMac());
        String topic = "SmallDatasetTopic";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "correctMinOffsetWithSmallDatasetReadAheadOptimizationTest");
        FileUtils.deleteDirectory(tmpDir);
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setCorrectMinOffsetMadviseEnable(true);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
            storeConfig.getMappedFileSizeConsumeQueue(), messageStore);

        // Test with very small dataset (edge case for binary search)
        int messageCount = 10;
        int messageSize = 100;
        for (int i = 0; i < messageCount; i++) {
            DispatchRequest dispatchRequest = new DispatchRequest(
                topic, queueId, messageSize * i, messageSize, 0, 0, i, null, null, 0, 0, null);
            consumeQueue.putMessagePositionInfoWrapper(dispatchRequest);
        }

        // Correct with various offsets
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(5 * messageSize);
        Assert.assertEquals(5, consumeQueue.getMinOffsetInQueue());

        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(0L);
        Assert.assertEquals(0, consumeQueue.getMinOffsetInQueue());

        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(9 * messageSize);
        Assert.assertEquals(9, consumeQueue.getMinOffsetInQueue());

        consumeQueue.destroy();
        FileUtils.deleteDirectory(tmpDir);
    }

    @Test
    public void correctMinOffsetWithEmptyQueueReadAheadOptimizationTest() throws IOException {
        Assume.assumeTrue(!MixAll.isWindows() && !MixAll.isMac());
        String topic = "EmptyQueueTopic";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "correctMinOffsetWithEmptyQueueReadAheadOptimizationTest");
        FileUtils.deleteDirectory(tmpDir);
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setCorrectMinOffsetMadviseEnable(true);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        ConsumeQueue consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
            storeConfig.getMappedFileSizeConsumeQueue(), messageStore);

        // Test with empty queue - should handle gracefully without madvise errors
        consumeQueue.setMinLogicOffset(0L);
        consumeQueue.correctMinOffset(0L);
        Assert.assertEquals(0, consumeQueue.getMinOffsetInQueue());

        consumeQueue.destroy();
        FileUtils.deleteDirectory(tmpDir);
    }

    @Test
    public void testCorrectMinOffsetAfterAllFilesDeleted() throws IOException {
        String topic = "T1";
        int queueId = 0;
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        File tmpDir = Files.createTempDirectory("testCorrectMinOffsetAfterAllFilesDeleted").toFile();
        storeConfig.setStorePathRootDir(tmpDir.getAbsolutePath());
        storeConfig.setEnableConsumeQueueExt(false);
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);

        RunningFlags runningFlags = new RunningFlags();
        Mockito.when(messageStore.getRunningFlags()).thenReturn(runningFlags);

        StoreCheckpoint storeCheckpoint = Mockito.mock(StoreCheckpoint.class);
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(storeCheckpoint);

        ConsumeQueue consumeQueue = null;
        ConsumeQueue reloadedConsumeQueue = null;
        try {
            consumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
                storeConfig.getMappedFileSizeConsumeQueue(), messageStore);

            int max = 10;
            int messageSize = 100;
            for (int i = 0; i < max; ++i) {
                DispatchRequest dispatchRequest = new DispatchRequest(topic, queueId, messageSize * i, messageSize, 0, 0, i,
                    null, null, 0, 0, null);
                consumeQueue.putMessagePositionInfoWrapper(dispatchRequest);
            }

            File consumeQueueDir = new File(storeConfig.getStorePathRootDir(), topic + File.separator + queueId);
            Assert.assertTrue(consumeQueueDir.exists());

            consumeQueue.setMinLogicOffset(ConsumeQueue.CQ_STORE_UNIT_SIZE);
            consumeQueue.setMaxPhysicOffset(max * messageSize);
            consumeQueue.destroy();
            consumeQueue = null;
            FileUtils.deleteQuietly(consumeQueueDir);
            Assert.assertFalse(consumeQueueDir.exists());

            reloadedConsumeQueue = new ConsumeQueue(topic, queueId, storeConfig.getStorePathRootDir(),
                storeConfig.getMappedFileSizeConsumeQueue(), messageStore);
            Assert.assertTrue(reloadedConsumeQueue.load());
            reloadedConsumeQueue.recover();
            reloadedConsumeQueue.setMinLogicOffset(ConsumeQueue.CQ_STORE_UNIT_SIZE);
            reloadedConsumeQueue.setMaxPhysicOffset(max * messageSize);
            reloadedConsumeQueue.correctMinOffset(0L);
            Assert.assertEquals(0L, reloadedConsumeQueue.getMinLogicOffset());
            Assert.assertEquals(-1L, reloadedConsumeQueue.getMaxPhysicOffset());
        } finally {
            if (reloadedConsumeQueue != null) {
                reloadedConsumeQueue.destroy();
            }
            if (consumeQueue != null) {
                consumeQueue.destroy();
            }
            FileUtils.deleteQuietly(tmpDir);
        }
    }

    private ConsumeQueue mockConsumeQueueForAppend(MappedFileQueue mappedFileQueue,
        MessageStoreConfig storeConfig) throws IllegalAccessException {
        DefaultMessageStore messageStore = Mockito.mock(DefaultMessageStore.class);
        Mockito.when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);
        MessageStoreStateMachine stateMachine = Mockito.mock(MessageStoreStateMachine.class);
        Mockito.when(stateMachine.getCurrentState())
            .thenReturn(MessageStoreStateMachine.MessageStoreState.RECOVER_COMMITLOG_OK);
        Mockito.when(messageStore.getStateMachine()).thenReturn(stateMachine);
        Mockito.when(messageStore.getRunningFlags()).thenReturn(new RunningFlags());
        Mockito.when(messageStore.getStoreCheckpoint()).thenReturn(Mockito.mock(StoreCheckpoint.class));
        ConsumeQueue consumeQueue = new ConsumeQueue(TOPIC, QUEUE_ID, STORE_PATH, CQ_FILE_SIZE,
            messageStore, Mockito.mock(ConsumeQueueStore.class));
        FieldUtils.writeField(consumeQueue, "mappedFileQueue", mappedFileQueue, true);
        return consumeQueue;
    }

    @Test
    public void testPutMessagePositionInfoShouldNotAdvanceMaxPhysicOffsetWhenAppendFails() throws Exception {
        MappedFileQueue mappedFileQueue = Mockito.mock(MappedFileQueue.class);
        MappedFile mappedFile = Mockito.mock(MappedFile.class);
        Mockito.when(mappedFileQueue.getLastMappedFile(Mockito.anyLong())).thenReturn(mappedFile);
        Mockito.when(mappedFile.hold()).thenReturn(true);
        Mockito.when(mappedFile.appendMessage(Mockito.any(byte[].class))).thenReturn(false, true);

        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setPutConsumeQueueDataByFileChannel(false);
        ConsumeQueue consumeQueue = mockConsumeQueueForAppend(mappedFileQueue, storeConfig);

        Method method = ConsumeQueue.class.getDeclaredMethod("putMessagePositionInfo",
            long.class, int.class, long.class, long.class);
        method.setAccessible(true);

        Assert.assertFalse((Boolean) method.invoke(consumeQueue, 1000L, 100, 0L, 0L));
        Assert.assertEquals(-1L, consumeQueue.getMaxPhysicOffset());

        Assert.assertTrue((Boolean) method.invoke(consumeQueue, 1000L, 100, 0L, 0L));
        Assert.assertEquals(1100L, consumeQueue.getMaxPhysicOffset());
        Mockito.verify(mappedFile, Mockito.times(2)).appendMessage(Mockito.any(byte[].class));
    }

    @Test
    public void testPutMessagePositionInfoShouldNotAdvanceMaxPhysicOffsetWhenFileChannelAppendFails() throws Exception {
        MappedFileQueue mappedFileQueue = Mockito.mock(MappedFileQueue.class);
        MappedFile mappedFile = Mockito.mock(MappedFile.class);
        Mockito.when(mappedFileQueue.getLastMappedFile(Mockito.anyLong())).thenReturn(mappedFile);
        Mockito.when(mappedFile.hold()).thenReturn(true);
        Mockito.when(mappedFile.appendMessageUsingFileChannel(Mockito.any(byte[].class))).thenReturn(false);

        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setPutConsumeQueueDataByFileChannel(true);
        ConsumeQueue consumeQueue = mockConsumeQueueForAppend(mappedFileQueue, storeConfig);

        Method method = ConsumeQueue.class.getDeclaredMethod("putMessagePositionInfo",
            long.class, int.class, long.class, long.class);
        method.setAccessible(true);

        Assert.assertFalse((Boolean) method.invoke(consumeQueue, 1000L, 100, 0L, 0L));
        Assert.assertEquals(-1L, consumeQueue.getMaxPhysicOffset());
    }

    @Test
    public void testTransientAppendFailureDoesNotDropMessageOrShiftNextOffset() throws Exception {
        MappedFileQueue mappedFileQueue = Mockito.mock(MappedFileQueue.class);
        MappedFile mappedFile = Mockito.mock(MappedFile.class);
        Mockito.when(mappedFileQueue.getLastMappedFile(Mockito.anyLong())).thenReturn(mappedFile);
        Mockito.when(mappedFile.hold()).thenReturn(true);
        Mockito.when(mappedFile.appendMessage(Mockito.any(byte[].class))).thenReturn(false, true);

        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setEnableConsumeQueueExt(false);
        storeConfig.setPutConsumeQueueDataByFileChannel(false);
        ConsumeQueue consumeQueue = mockConsumeQueueForAppend(mappedFileQueue, storeConfig);

        DispatchRequest request = new DispatchRequest(TOPIC, QUEUE_ID, 0L, 1000L, 100, 0L);
        consumeQueue.putMessagePositionInfoWrapper(request);

        Assert.assertEquals(1100L, consumeQueue.getMaxPhysicOffset());
        Mockito.verify(mappedFile, Mockito.times(2)).appendMessage(Mockito.any(byte[].class));
    }
}
