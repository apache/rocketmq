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

package org.apache.rocketmq.store.queue;

import java.io.File;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.attribute.CQType;
import org.apache.rocketmq.common.attribute.TopicMessageType;
import org.apache.rocketmq.common.constant.PermName;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.ConsumeQueue;
import org.apache.rocketmq.store.DefaultMessageStore;
import org.apache.rocketmq.store.DispatchRequest;
import org.apache.rocketmq.store.PutMessageResult;
import org.apache.rocketmq.store.PutMessageStatus;
import org.apache.rocketmq.store.StoreType;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import static org.apache.rocketmq.common.TopicFilterType.SINGLE_TAG;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;

@RunWith(MockitoJUnitRunner.class)
public class CombineConsumeQueueStoreTest extends QueueTestBase {
    private DefaultMessageStore messageStore;
    private MessageStoreConfig messageStoreConfig;
    private ConcurrentMap<String, TopicConfig> topicConfigTableMap;

    String topic = UUID.randomUUID().toString();
    final int queueId = 0;
    final int msgNum = 100;
    final int msgSize = 1000;

    @Before
    public void init() throws Exception {
        this.topicConfigTableMap = new ConcurrentHashMap<>();
        messageStoreConfig = new MessageStoreConfig();
    }

    @After
    public void destroy() {
        if (!messageStore.isShutdown()) {
            messageStore.shutdown();
        }
        messageStore.destroy();

        File file = new File(messageStore.getMessageStoreConfig().getStorePathRootDir());
        UtilAll.deleteFile(file);
    }

    @Test(expected = IllegalArgumentException.class)
    public void CombineConsumeQueueStore_EmptyLoadingCQTypes_ThrowsException() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);

        messageStoreConfig.setCombineCQLoadingCQTypes("");
        new CombineConsumeQueueStore(messageStore);
    }

    @Test(expected = IllegalArgumentException.class)
    public void CombineConsumeQueueStore_LoadingCQTypesNotContainsRocksdb_ThrowsException() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);

        messageStoreConfig.setCombineCQLoadingCQTypes(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineCQUseRocksdbForLmq(true);
        new CombineConsumeQueueStore(messageStore);
    }

    @Test(expected = IllegalArgumentException.class)
    public void CombineConsumeQueueStore_assignOffsetStoreIsRocksdb_ThrowsException() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);

        messageStoreConfig.setCombineCQUseRocksdbForLmq(true);
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        new CombineConsumeQueueStore(messageStore);
    }

    @Test(expected = IllegalArgumentException.class)
    public void CombineConsumeQueueStore_selectiveDoubleWrite_assignOffsetStoreIsRocksdb_ThrowsException() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);

        messageStoreConfig.setRocksdbCQSelectiveDoubleWriteEnable(true);
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        new CombineConsumeQueueStore(messageStore);
    }

    @Test(expected = IllegalArgumentException.class)
    public void CombineConsumeQueueStore_selectiveDoubleWrite_readStoreIsRocksdb_ThrowsException() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);

        messageStoreConfig.setRocksdbCQSelectiveDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        new CombineConsumeQueueStore(messageStore);
    }

    @Test
    public void CombineConsumeQueueStore_InitializesConsumeQueueStore() throws Exception {
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        {
            messageStoreConfig.setCombineCQLoadingCQTypes("default");
            messageStoreConfig.setCombineCQPreferCQType("default");
            CombineConsumeQueueStore store = new CombineConsumeQueueStore(messageStore);
            assertNotNull(store.getConsumeQueueStore());
            assertNull(store.getRocksDBConsumeQueueStore());
        }

        {
            messageStoreConfig.setCombineCQLoadingCQTypes("defaultRocksDB");
            messageStoreConfig.setCombineCQPreferCQType("defaultRocksDB");
            messageStoreConfig.setCombineAssignOffsetCQType("defaultRocksDB");
            CombineConsumeQueueStore store = new CombineConsumeQueueStore(messageStore);
            assertNull(store.getConsumeQueueStore());
            assertNotNull(store.getRocksDBConsumeQueueStore());
            assertTrue(store.getCurrentReadStore() instanceof RocksDBConsumeQueueStore);
        }

        {
            messageStoreConfig.setCombineCQLoadingCQTypes(";;default;defaultRocksDB;");
            messageStoreConfig.setCombineCQPreferCQType("defaultRocksDB");
            CombineConsumeQueueStore store = new CombineConsumeQueueStore(messageStore);
            assertNotNull(store.getConsumeQueueStore());
            assertNotNull(store.getRocksDBConsumeQueueStore());
            assertTrue(store.getCurrentReadStore() instanceof RocksDBConsumeQueueStore);
        }

        {
            messageStoreConfig.setCombineCQLoadingCQTypes("default;defaultRocksDB");
            messageStoreConfig.setCombineCQPreferCQType("defaultRocksDB");
            CombineConsumeQueueStore store = new CombineConsumeQueueStore(messageStore);
            assertTrue(store.getCurrentReadStore() instanceof RocksDBConsumeQueueStore);
        }

    }

    @Test
    public void testIterator() throws Exception {
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        //The initial min max offset, before and after the creation of consume queue
        assertEquals(0, messageStore.getMaxOffsetInQueue(topic, queueId));
        assertEquals(0, messageStore.getMinOffsetInQueue(topic, queueId));

        ConsumeQueueInterface consumeQueue = messageStore.getConsumeQueue(topic, queueId);
        assertEquals(CQType.SimpleCQ, consumeQueue.getCQType());
        assertEquals(0, consumeQueue.getMaxOffsetInQueue());
        assertEquals(0, consumeQueue.getMinOffsetInQueue());
        assertEquals(0, messageStore.getMaxOffsetInQueue(topic, queueId));
        assertEquals(0, messageStore.getMinOffsetInQueue(topic, queueId));

        for (int i = 0; i < msgNum; i++) {
            DispatchRequest request = new DispatchRequest(topic, queueId, i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, null, null, 0, 0, null);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        await().atMost(1, TimeUnit.SECONDS).untilAsserted(() -> {
            checkCQ(consumeQueue, msgNum, msgSize);

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            ConsumeQueueInterface rocksDBConsumeQueue = combineConsumeQueueStore.getRocksDBConsumeQueueStore().getConsumeQueue(topic, queueId);
            assertEquals(CQType.RocksDBCQ, rocksDBConsumeQueue.getCQType());
            assertEquals(msgNum, rocksDBConsumeQueue.getMaxOffsetInQueue());
            checkCQ(rocksDBConsumeQueue, msgNum, msgSize);
        });
    }

    @Test
    public void testIterator_combineCQUseRocksdbForLmq() throws Exception {
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQUseRocksdbForLmq(true);
        messageStoreConfig.setEnableLmq(true);
        messageStoreConfig.setEnableMultiDispatch(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        assertEquals(0, messageStore.getMaxOffsetInQueue(lmqName, queueId));
        assertEquals(0, messageStore.getMinOffsetInQueue(lmqName, queueId));

        ConsumeQueueInterface consumeQueue = messageStore.getConsumeQueue(lmqName, queueId);
        assertEquals(CQType.RocksDBCQ, consumeQueue.getCQType());
        assertEquals(0, consumeQueue.getMaxOffsetInQueue());
        assertEquals(0, consumeQueue.getMinOffsetInQueue());
        assertEquals(0, messageStore.getMaxOffsetInQueue(lmqName, queueId));
        assertEquals(0, messageStore.getMinOffsetInQueue(lmqName, queueId));

        for (int i = 0; i < msgNum; i++) {
            Map<String, String> propertyMap = new HashMap<>();
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_QUEUE_OFFSET, String.valueOf(i));
            DispatchRequest request = new DispatchRequest(topic, queueId, i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, null, null, 0, 0, propertyMap);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            checkCQ(consumeQueue, msgNum, msgSize);

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            ConsumeQueueInterface rocksDBConsumeQueue = combineConsumeQueueStore.getRocksDBConsumeQueueStore().getConsumeQueue(lmqName, queueId);
            ConsumeQueueInterface fileConsumeQueue = combineConsumeQueueStore.getConsumeQueueStore().getConsumeQueue(lmqName, queueId);

            assertNotSame(consumeQueue, rocksDBConsumeQueue);
            assertNull(fileConsumeQueue); // not exist in file CQ store
            assertEquals(msgNum, rocksDBConsumeQueue.getMaxOffsetInQueue());
            assertNull(combineConsumeQueueStore.getRocksDBConsumeQueueStore().getConsumeQueueTable().get(lmqName));
        });

        CombineConsumeQueueStore store = (CombineConsumeQueueStore) messageStore.getQueueStore();
        assertEquals(1, store.getLmqNum());
        assertTrue(store.deleteTopic(lmqName));
        assertEquals(0, store.getLmqNum());
        assertFalse(store.isLmqExist(lmqName));
        assertNull(store.getRocksDBConsumeQueueStore().get(lmqName, queueId, 0));
        assertEquals(0, store.getLmqQueueOffset(lmqName, queueId));
        assertNull(store.getRocksDBConsumeQueueStore().getConsumeQueueTable().get(lmqName));
    }

    @Test
    public void testRecoverDispatchesFromTheLowestWatermarkOfInnerStores() throws Exception {
        final String path = createBaseDir();
        FileUtils.deleteDirectory(new File(path));
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        final long firstMsgEnd;
        final long lastMsgEnd;
        {
            // both stores dispatch the first real message
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
            firstMsgEnd = result.getAppendMessageResult().getWroteOffset() + result.getAppendMessageResult().getWroteBytes();

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(firstMsgEnd, combineConsumeQueueStore.getConsumeQueueStore().getMaxPhyOffsetInConsumeQueue());
                assertEquals(firstMsgEnd, combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxPhyOffsetInConsumeQueue());
            });

            messageStore.shutdown();
        }

        {
            // a rocksdb-only store dispatches the remaining real messages, so the file CQ stays at the first
            // message while the rocksdb CQ and the commitlog move ahead, leaving a persistent watermark gap
            messageStoreConfig.setCombineCQLoadingCQTypes(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            long wroteEnd = firstMsgEnd;
            for (int i = 1; i < 11; i++) {
                PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
                assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
                wroteEnd = result.getAppendMessageResult().getWroteOffset() + result.getAppendMessageResult().getWroteBytes();
            }
            lastMsgEnd = wroteEnd;

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertEquals(lastMsgEnd,
                combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxPhyOffsetInConsumeQueue()));

            messageStore.shutdown();
        }

        {
            // recover with both stores again, the file store lags behind the rocksdb store
            messageStoreConfig.setCombineCQLoadingCQTypes(StoreType.DEFAULT.getStoreType() + ";" + StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
            messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
            messageStoreConfig.setRecheckReputOffsetFromCq(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            // the commitlog recovery dispatches from the lowest watermark across the inner stores and
            // re-dispatches everything above it, so the gap of the lagging file store is filled during the load
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(lastMsgEnd, combineConsumeQueueStore.getConsumeQueueStore().getMaxPhyOffsetInConsumeQueue());
                assertEquals(lastMsgEnd, combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxPhyOffsetInConsumeQueue());
            });

            // recheckReputOffsetFromCq reads the same lowest watermark, but start() drains the reput until the
            // commitlog end before it returns, so the reput start offset is not observable from the outside
            messageStore.start();
        }
    }

    @Test
    public void testDispatchFromPhyOffsetSkipsStoreWithoutWatermark() throws Exception {
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        // only the file store ever dispatches, so the rocksdb offset column family holds no checkpoint
        for (int i = 0; i < 2; i++) {
            fileStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, i * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
        }
        assertEquals(0L, rocksdbStore.getMaxPhyOffsetInConsumeQueue());
        assertTrue(fileStore.getMaxPhyOffsetInConsumeQueue() > 0);

        // a store without a watermark must not drag the minimum down to 0
        assertEquals(fileStore.getMaxPhyOffsetInConsumeQueue(),
            (long) combineConsumeQueueStore.getDispatchFromPhyOffset(true));
    }

    @Test
    public void testAbnormalRecoveryKeepsTheZeroWatermarkOfTheFileStore() throws Exception {
        final String path = createBaseDir();
        FileUtils.deleteDirectory(new File(path));
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        {
            // the rocksdb store gets a real watermark, its recover() snapshots it on the next load
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(
                combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxPhyOffsetInConsumeQueue() > 0));

            messageStore.shutdown();
        }

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
            RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

            // a never landed flush checkpoint, so the abnormal recovery watermark of the file store is a real 0
            messageStore.getStoreCheckpoint().setLogicsPhysicalOffset(0);

            assertEquals(0L, (long) fileStore.getDispatchFromPhyOffset(false));
            assertTrue(rocksdbStore.getDispatchFromPhyOffset(false) > 0);
            // the file store is visited first, its 0 must survive the later rocksdb watermark
            assertEquals(0L, (long) combineConsumeQueueStore.getDispatchFromPhyOffset(false));
        }
    }

    @Test
    public void testEmptyAssignStoreKeepsTheFullReplay() throws Exception {
        assertEmptyAssignStoreReplaysEverything(false);
    }

    @Test
    public void testEmptyAssignStoreKeepsTheFullReplayWithRecheck() throws Exception {
        assertEmptyAssignStoreReplaysEverything(true);
    }

    private void assertEmptyAssignStoreReplaysEverything(boolean recheckReputOffsetFromCq) throws Exception {
        final String path = createBaseDir();
        FileUtils.deleteDirectory(new File(path));
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));
        final List<Long> phyOffsets = new ArrayList<>();

        {
            // only the rocksdb store ever dispatches, so the file store of the next load holds nothing at all
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStoreConfig.setRecheckReputOffsetFromCq(recheckReputOffsetFromCq);
            messageStoreConfig.setCombineCQLoadingCQTypes(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            for (int i = 0; i < 2; i++) {
                PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
                assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
                phyOffsets.add(result.getAppendMessageResult().getWroteOffset());
            }

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertEquals(2L,
                combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxOffsetInQueue(topic, queueId)));

            messageStore.shutdown();
        }

        {
            // the file store becomes the assign store and has no watermark at all. The assign store is never
            // skipped, so the commitlog recovery replays everything into the empty file store instead of
            // selecting the rocksdb end, which would leave the file store empty and reuse logical offset 0.
            messageStoreConfig.setCombineCQLoadingCQTypes(
                StoreType.DEFAULT.getStoreType() + ";" + StoreType.DEFAULT_ROCKSDB.getStoreType());
            messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
            messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
            RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(2L, fileStore.getConsumeQueue(topic, queueId).getMaxOffsetInQueue());
                assertEquals(2L, rocksdbStore.getMaxOffsetInQueue(topic, queueId));
            });

            // every replayed record of both stores points at the physical offset it was appended at
            for (int i = 0; i < 2; i++) {
                CqUnit fileUnit = fileStore.getConsumeQueue(topic, queueId).get(i);
                CqUnit rocksdbUnit = rocksdbStore.getConsumeQueue(topic, queueId).get(i);
                assertNotNull(fileUnit);
                assertNotNull(rocksdbUnit);
                assertEquals((long) phyOffsets.get(i), fileUnit.getPos());
                assertEquals((long) phyOffsets.get(i), rocksdbUnit.getPos());
            }

            // the next append must not reuse a logical offset of the records that were just replayed
            messageStore.start();
            PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
            assertEquals(2L, result.getAppendMessageResult().getLogicsOffset());
        }
    }

    @Test
    public void testDispatchFromPhyOffsetWithoutAnyWatermark() throws Exception {
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();

        // an empty store has no watermark at all, which is not a real 0, so the commitlog recovery dispatches from
        // its beginning instead of skipping the very first message at phyOffset 0
        assertEquals(-1L, (long) combineConsumeQueueStore.getRocksDBConsumeQueueStore().getDispatchFromPhyOffset(true));
        assertEquals(-1L, (long) combineConsumeQueueStore.getDispatchFromPhyOffset(true));
    }

    @Test
    public void testRecheckReadsTheLiveMaxPhyOffset() throws Exception {
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        // the file store takes two entries, the rocksdb store a single lagging one, which is what a selective
        // double write leaves behind when the last LITE message is behind the traffic
        for (int i = 0; i < 2; i++) {
            fileStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, (i + 1) * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
        }
        rocksdbStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, msgSize,
            msgSize, 0, System.currentTimeMillis(), 0, null, null, 0, 0, null));
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            assertTrue(rocksdbStore.getMaxPhyOffsetInConsumeQueue() > 0));

        // the recheck takes the live max of the inner stores, so a lagging store never rewinds the reput
        assertTrue(rocksdbStore.getMaxPhyOffsetInConsumeQueue() < fileStore.getMaxPhyOffsetInConsumeQueue());
        assertEquals(fileStore.getMaxPhyOffsetInConsumeQueue(),
            combineConsumeQueueStore.getMaxPhyOffsetInConsumeQueue());
    }

    @Test
    public void testRecheckIsNotAffectedByTheRecoverySnapshot() throws Exception {
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        // the snapshot recovered on load belongs to the recovery only and stays untouched afterwards
        assertEquals(-1L, (long) rocksdbStore.getDispatchFromPhyOffset(true));

        long firstMsgEnd = 0;
        long lastMsgEnd = 0;
        for (int i = 0; i < 2; i++) {
            PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
            long msgEnd = result.getAppendMessageResult().getWroteOffset()
                + result.getAppendMessageResult().getWroteBytes();
            if (i == 0) {
                firstMsgEnd = msgEnd;
            }
            lastMsgEnd = msgEnd;
        }
        final long truncateTo = firstMsgEnd;
        final long dispatchEnd = lastMsgEnd;
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            assertEquals(dispatchEnd, rocksdbStore.getMaxPhyOffsetInConsumeQueue()));

        // a truncated checkpoint is picked up by the recheck, which reads the live value instead of the snapshot
        rocksdbStore.truncateDirty(truncateTo);
        assertEquals(truncateTo, rocksdbStore.getMaxPhyOffsetInConsumeQueue());
        assertEquals(-1L, (long) rocksdbStore.getDispatchFromPhyOffset(true));
    }

    @Test
    public void testRecheckReadsTheCheckpointTruncatedByTheRecovery() throws Exception {
        final String path = createBaseDir();
        FileUtils.deleteDirectory(new File(path));
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        final long firstMsgEnd;
        final int secondMsgBytes;
        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStoreConfig.setRecheckReputOffsetFromCq(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            PutMessageResult first = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, first.getPutMessageStatus());
            firstMsgEnd = first.getAppendMessageResult().getWroteOffset()
                + first.getAppendMessageResult().getWroteBytes();

            PutMessageResult second = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, second.getPutMessageStatus());
            assertEquals(firstMsgEnd, second.getAppendMessageResult().getWroteOffset());
            secondMsgBytes = second.getAppendMessageResult().getWroteBytes();

            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertEquals(2L,
                combineConsumeQueueStore.getRocksDBConsumeQueueStore().getMaxOffsetInQueue(topic, queueId)));

            messageStore.shutdown();
        }

        // the second record is invalidated on disk, so the next load truncates the log and the checkpoint
        File commitLogFile = new File(messageStoreConfig.getStorePathCommitLog(), String.format("%020d", 0));
        try (RandomAccessFile raf = new RandomAccessFile(commitLogFile, "rw")) {
            raf.seek(firstMsgEnd + secondMsgBytes / 2);
            raf.write(0xFF);
        }

        messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
        assertTrue(messageStore.load());
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        // the recheck reads the checkpoint the recovery truncated, so the reput resumes at the truncated end
        assertEquals(firstMsgEnd, messageStore.getReputFromOffset());
        assertEquals(1L, rocksdbStore.getMaxOffsetInQueue(topic, queueId));

        // a replacement record written at the truncated end reaches its consume queue
        PutMessageResult replacement = messageStore.putMessage(buildMessage(topic, -1));
        assertEquals(PutMessageStatus.PUT_OK, replacement.getPutMessageStatus());
        assertEquals(firstMsgEnd, replacement.getAppendMessageResult().getWroteOffset());
        assertEquals(1L, replacement.getAppendMessageResult().getLogicsOffset());

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            CqUnit unit = rocksdbStore.getConsumeQueue(topic, queueId).get(1L);
            assertNotNull(unit);
            assertEquals(firstMsgEnd, unit.getPos());
            assertEquals(replacement.getAppendMessageResult().getWroteBytes(), unit.getSize());
        });
    }

    @Test
    public void testForEachQueueKeyVisitsEachKeyOnceFromTheReadStoreFirst() throws Exception {
        String fileOnlyTopic = UUID.randomUUID().toString();
        String rocksdbOnlyTopic = UUID.randomUUID().toString();
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));
        topicConfigTableMap.put(fileOnlyTopic, new TopicConfig(fileOnlyTopic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));
        topicConfigTableMap.put(rocksdbOnlyTopic, new TopicConfig(rocksdbOnlyTopic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT.getStoreType());
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        // topic reaches both stores, the other two reach a single store each
        for (int i = 0; i < 2; i++) {
            fileStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, i * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
            fileStore.putMessagePositionInfoWrapper(new DispatchRequest(fileOnlyTopic, queueId, i * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
            rocksdbStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, i * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
            rocksdbStore.putMessagePositionInfoWrapper(new DispatchRequest(rocksdbOnlyTopic, queueId, i * msgSize,
                msgSize, i, System.currentTimeMillis(), i, null, null, 0, 0, null));
        }
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(2L, rocksdbStore.getMaxOffsetInQueue(topic, queueId));
            assertEquals(2L, rocksdbStore.getMaxOffsetInQueue(rocksdbOnlyTopic, queueId));
        });

        // every key is visited exactly once, the current read store first
        List<String> visited = new ArrayList<>();
        combineConsumeQueueStore.forEachQueueKey((queueTopic, qId) -> {
            visited.add(queueTopic + "-" + qId);
            return true;
        });
        assertEquals(3, visited.size());
        assertTrue(visited.contains(topic + "-" + queueId));
        assertTrue(visited.contains(fileOnlyTopic + "-" + queueId));
        assertTrue(visited.contains(rocksdbOnlyTopic + "-" + queueId));
        assertTrue(visited.indexOf(fileOnlyTopic + "-" + queueId) < visited.indexOf(rocksdbOnlyTopic + "-" + queueId));

        // a visitor that stops in the first store must not reach the remaining ones
        List<String> stopped = new ArrayList<>();
        combineConsumeQueueStore.forEachQueueKey((queueTopic, qId) -> {
            stopped.add(queueTopic + "-" + qId);
            return false;
        });
        assertEquals(1, stopped.size());
        assertFalse(stopped.contains(rocksdbOnlyTopic + "-" + queueId));
    }

    @Test
    public void testVerifyWithRocksdbAssignFailsWhenTheFileStoreLagsBehind() throws Exception {
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        // assign=rocksdb with read=file, both stores dispatch the real messages of the topic
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQPreferCQType(StoreType.DEFAULT.getStoreType());
        messageStoreConfig.setCombineAssignOffsetCQType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();

        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore fileStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksdbStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        long wroteEnd = 0;
        for (int i = 0; i < 2; i++) {
            PutMessageResult result = messageStore.putMessage(buildMessage(topic, -1));
            assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
            wroteEnd = result.getAppendMessageResult().getWroteOffset() + result.getAppendMessageResult().getWroteBytes();
        }
        final long dispatchEnd = wroteEnd;
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(2L, fileStore.getConsumeQueue(topic, queueId).getMaxOffsetInQueue());
            assertEquals(2L, rocksdbStore.getMaxOffsetInQueue(topic, queueId));
        });

        // the rocksdb store alone takes three more entries, so the file store lags behind the assign store
        for (int i = 0; i < 3; i++) {
            rocksdbStore.putMessagePositionInfoWrapper(new DispatchRequest(topic, queueId, dispatchEnd + i * msgSize,
                msgSize, 2 + i, System.currentTimeMillis(), 2 + i, null, null, 0, 0, null));
        }
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            assertEquals(5L, rocksdbStore.getMaxOffsetInQueue(topic, queueId)));
        assertEquals(2L, fileStore.getConsumeQueue(topic, queueId).getMaxOffsetInQueue());

        // a file store that lags behind the assign store is a readable-condition failure: the file CQ is
        // aligned to the rocksdb watermark and the startup is refused
        try {
            combineConsumeQueueStore.start();
            fail("a lagging file store must not satisfy the readable conditions");
        } catch (RuntimeException e) {
            assertTrue(e.getMessage().contains("not satisfied readable conditions"));
        }
        assertEquals(5L, fileStore.getConsumeQueue(topic, queueId).getMaxOffsetInQueue());
        assertEquals(5L, rocksdbStore.getMaxOffsetInQueue(topic, queueId));
    }

    private void checkCQ(ConsumeQueueInterface consumeQueue, int msgNum,
        int msgSize) {
        assertEquals(0, consumeQueue.getMinLogicOffset());
        assertEquals(0, consumeQueue.getMinOffsetInQueue());
        assertEquals(msgNum, consumeQueue.getMaxOffsetInQueue());
        assertEquals(msgNum, consumeQueue.getMessageTotalInQueue());

        assertNull(consumeQueue.iterateFrom(-1));
        assertNull(consumeQueue.iterateFrom(msgNum));

        {
            CqUnit first = consumeQueue.getEarliestUnit();
            assertNotNull(first);
            assertEquals(0, first.getQueueOffset());
            assertEquals(msgSize, first.getSize());
            assertTrue(first.isTagsCodeValid());
        }
        {
            CqUnit last = consumeQueue.getLatestUnit();
            assertNotNull(last);
            assertEquals(msgNum - 1, last.getQueueOffset());
            assertEquals(msgSize, last.getSize());
            assertTrue(last.isTagsCodeValid());
        }

        for (int i = 0; i < msgNum; i++) {
            ReferredIterator<CqUnit> iterator = consumeQueue.iterateFrom(i);
            assertNotNull(iterator);
            long queueOffset = i;
            while (iterator.hasNext()) {
                CqUnit cqUnit = iterator.next();
                assertEquals(queueOffset, cqUnit.getQueueOffset());
                assertEquals(queueOffset * msgSize, cqUnit.getPos());
                assertEquals(msgSize, cqUnit.getSize());
                assertTrue(cqUnit.isTagsCodeValid());
                assertEquals(queueOffset, cqUnit.getTagsCode());
                assertEquals(queueOffset, cqUnit.getValidTagsCodeAsLong().longValue());
                assertEquals(1, cqUnit.getBatchNum());
                assertNull(cqUnit.getCqExtUnit());
                queueOffset++;
            }
            assertEquals(msgNum, queueOffset);
        }
    }

    @Test
    public void testInitializeWithOffset() throws Exception {
        final String path = createBaseDir();
        FileUtils.deleteDirectory(new File(path));
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();

            ConsumeQueueStoreInterface consumeQueueStoreInterface = messageStore.getQueueStore();
            assertTrue(consumeQueueStoreInterface instanceof CombineConsumeQueueStore);
            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) consumeQueueStoreInterface;
            ConsumeQueueStore consumeQueueStore = combineConsumeQueueStore.getConsumeQueueStore();
            RocksDBConsumeQueueStore rocksDBConsumeQueueStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();
            assertNotNull(consumeQueueStore);
            assertNotNull(rocksDBConsumeQueueStore);

            ConsumeQueueInterface rocksDBConsumeQueue = rocksDBConsumeQueueStore.findOrCreateConsumeQueue(topic, queueId);
            consumeQueueStore.findOrCreateConsumeQueue(topic, queueId);
            rocksDBConsumeQueue.initializeWithOffset(100, 0);

            assertEquals(100, rocksDBConsumeQueue.getMaxOffsetInQueue());
            assertEquals(100, rocksDBConsumeQueue.getMinOffsetInQueue());

            rocksDBConsumeQueue.initializeWithOffset(200, 0);

            assertEquals(200, rocksDBConsumeQueue.getMaxOffsetInQueue());
            assertEquals(200, rocksDBConsumeQueue.getMinOffsetInQueue());

            messageStore.start();

            assertEquals(0, rocksDBConsumeQueue.getMaxOffsetInQueue());
            assertEquals(0, rocksDBConsumeQueue.getMinOffsetInQueue());

            ConsumeQueue consumeQueue = (ConsumeQueue) consumeQueueStore.findOrCreateConsumeQueue(topic, queueId);

            for (int i = 0; i < msgNum; i++) {
                MessageExtBrokerInner msg = new MessageExtBrokerInner();

                msg.setQueueId(queueId);
                msg.setBody(new byte[msgSize]);
                msg.setTopic(topic);
                msg.setTags("TAG1");

                msg.setTagsCode(MessageExtBrokerInner.tagsString2tagsCode(SINGLE_TAG, msg.getTags()));
                msg.setBornTimestamp(System.currentTimeMillis());
                msg.setReconsumeTimes(0);

                msg.setBornHost(new InetSocketAddress(9999));
                msg.setStoreHost(new InetSocketAddress(8888));

                messageStore.putMessage(msg);
            }

            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(msgNum, consumeQueue.getMaxOffsetInQueue());
                assertEquals(0, consumeQueue.getMinOffsetInQueue());
            });

            messageStore.shutdown();
        }

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();

            ConsumeQueueStoreInterface consumeQueueStoreInterface = messageStore.getQueueStore();
            assertTrue(consumeQueueStoreInterface instanceof CombineConsumeQueueStore);
            CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) consumeQueueStoreInterface;
            ConsumeQueueStore consumeQueueStore = combineConsumeQueueStore.getConsumeQueueStore();
            RocksDBConsumeQueueStore rocksDBConsumeQueueStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();
            assertNotNull(consumeQueueStore);
            assertNotNull(rocksDBConsumeQueueStore);

            consumeQueueStore.findOrCreateConsumeQueue(topic, queueId).initializeWithOffset(200, 0);

            ConsumeQueueInterface cq = rocksDBConsumeQueueStore.findOrCreateConsumeQueue(topic, queueId);
            assertEquals(msgNum, cq.getMaxOffsetInQueue());
            assertEquals(0, cq.getMinOffsetInQueue());

            combineConsumeQueueStore.verifyAndInitOffsetForAllStore(true);

            assertEquals(200, cq.getMaxOffsetInQueue());
            assertEquals(200, cq.getMinOffsetInQueue());

            messageStore.shutdown();
        }
    }

    @Test
    public void testVerifyAndInitOffsetForAllStore() throws Exception {
        final String path = createBaseDir();
        topicConfigTableMap.put(topic, new TopicConfig(topic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(false);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            messageStore.start();

            assertTrue(messageStore.getQueueStore() instanceof ConsumeQueueStore);

            for (int i = 0; i < msgNum; i++) {
                MessageExtBrokerInner msg = new MessageExtBrokerInner();

                msg.setQueueId(queueId);
                msg.setBody(new byte[msgSize]);
                msg.setTopic(topic);
                msg.setTags("TAG1");

                msg.setTagsCode(MessageExtBrokerInner.tagsString2tagsCode(SINGLE_TAG, msg.getTags()));
                msg.setBornTimestamp(System.currentTimeMillis());
                msg.setReconsumeTimes(0);

                msg.setBornHost(new InetSocketAddress(9999));
                msg.setStoreHost(new InetSocketAddress(8888));

                messageStore.putMessage(msg);
            }

            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                File cq = new File(path + File.separator + "consumequeue" + File.separator + topic + File.separator + queueId + File.separator + "00000000000000000000");
                assertTrue(cq.exists());
                assertEquals(msgNum, (long) messageStore.getQueueStore().getMaxOffset(topic, queueId));
                assertEquals(0, messageStore.getQueueStore().getMinOffsetInQueue(topic, queueId));
            });

            messageStore.shutdown();
        }

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            await().atMost(1, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(((CombineConsumeQueueStore) messageStore.getQueueStore()).verifyAndInitOffsetForAllStore(false));
            });
            messageStore.start();
            messageStore.shutdown();
        }

        {
            messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
            messageStore = (DefaultMessageStore) createMessageStore(path, false, topicConfigTableMap, messageStoreConfig);
            messageStore.load();
            await().atMost(1, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(((CombineConsumeQueueStore) messageStore.getQueueStore()).verifyAndInitOffsetForAllStore(false));
            });
            messageStore.start();
            messageStore.shutdown();
        }
    }

    @Test
    public void testLmqOffset_combineCQUseRocksdbForLmq() throws Exception {
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQUseRocksdbForLmq(true);
        messageStoreConfig.setEnableLmq(true);
        messageStoreConfig.setEnableMultiDispatch(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();
        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore consumeQueueStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksDBConsumeQueueStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        assertEquals(0, combineConsumeQueueStore.getLmqQueueOffset(lmqName, queueId));
        assertEquals(0, consumeQueueStore.getLmqQueueOffset(lmqName, queueId));
        assertEquals(0, rocksDBConsumeQueueStore.getLmqQueueOffset(lmqName, queueId));

        combineConsumeQueueStore.increaseLmqOffset(lmqName, queueId, (short) 100);
        assertEquals(100, combineConsumeQueueStore.getLmqQueueOffset(lmqName, queueId));
        assertEquals(0, consumeQueueStore.getLmqQueueOffset(lmqName, queueId));
        assertEquals(100, rocksDBConsumeQueueStore.getLmqQueueOffset(lmqName, queueId));
    }

    @Test
    public void testLmqNum_combineCQUseRocksdbForLmq() throws Exception {
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setCombineCQUseRocksdbForLmq(true);
        messageStoreConfig.setEnableLmq(true);
        messageStoreConfig.setEnableMultiDispatch(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();
        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore consumeQueueStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksDBConsumeQueueStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        assertEquals(0, combineConsumeQueueStore.getLmqNum());
        assertEquals(0, rocksDBConsumeQueueStore.getLmqNum());
        assertEquals(0, consumeQueueStore.getLmqNum());
        assertFalse(combineConsumeQueueStore.isLmqExist(lmqName));
        assertFalse(rocksDBConsumeQueueStore.isLmqExist(lmqName));
        assertFalse(consumeQueueStore.isLmqExist(lmqName));

        for (int i = 0; i < msgNum; i++) {
            Map<String, String> propertyMap = new HashMap<>();
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_QUEUE_OFFSET, String.valueOf(i));
            DispatchRequest request = new DispatchRequest(topic, queueId, i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, null, null, 0, 0, propertyMap);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(1, combineConsumeQueueStore.getLmqNum());
            assertEquals(1, rocksDBConsumeQueueStore.getLmqNum());
            assertEquals(0, consumeQueueStore.getLmqNum());

            assertTrue(combineConsumeQueueStore.isLmqExist(lmqName));
            assertTrue(rocksDBConsumeQueueStore.isLmqExist(lmqName));
            assertFalse(consumeQueueStore.isLmqExist(lmqName));
        });
    }

    @Test
    public void testSelectiveDoubleWrite() throws Exception {
        messageStoreConfig.setRocksdbCQDoubleWriteEnable(true);
        messageStoreConfig.setRocksdbCQSelectiveDoubleWriteEnable(true);
        messageStore = (DefaultMessageStore) createMessageStore(null, false, topicConfigTableMap, messageStoreConfig);
        messageStore.load();
        messageStore.start();
        CombineConsumeQueueStore combineConsumeQueueStore = (CombineConsumeQueueStore) messageStore.getQueueStore();
        ConsumeQueueStore consumeQueueStore = combineConsumeQueueStore.getConsumeQueueStore();
        RocksDBConsumeQueueStore rocksDBConsumeQueueStore = combineConsumeQueueStore.getRocksDBConsumeQueueStore();

        String liteTopic = "LiteTopic";
        String normalTopic = "NormalTopic";
        String retryTopic = MixAll.RETRY_GROUP_TOPIC_PREFIX + "CID_GROUP" + "+" + normalTopic;

        topicConfigTableMap.put(liteTopic, new TopicConfig(liteTopic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));
        topicConfigTableMap.get(liteTopic).setTopicMessageType(TopicMessageType.LITE);
        topicConfigTableMap.put(normalTopic, new TopicConfig(normalTopic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));
        topicConfigTableMap.put(retryTopic, new TopicConfig(retryTopic, 1, 1, PermName.PERM_WRITE | PermName.PERM_READ));

        ConsumeQueueInterface liteTopicCQ = combineConsumeQueueStore.getConsumeQueue(liteTopic, queueId);
        ConsumeQueueInterface normalTopicCQ = combineConsumeQueueStore.getConsumeQueue(normalTopic, queueId);
        ConsumeQueueInterface retryTopicCQ = combineConsumeQueueStore.getConsumeQueue(retryTopic, queueId);
        assertNull(liteTopicCQ);
        assertNull(normalTopicCQ);
        assertNull(retryTopicCQ);

        DispatchRequest request1 = new DispatchRequest(liteTopic, queueId, msgSize, msgSize, 0,
            System.currentTimeMillis(), 0, null, null, 0, 0, null);
        messageStore.getQueueStore().putMessagePositionInfoWrapper(request1);

        DispatchRequest request2 = new DispatchRequest(normalTopic, queueId, 2 * msgSize, msgSize, 0,
            System.currentTimeMillis(), 0, null, null, 0, 0, null);
        messageStore.getQueueStore().putMessagePositionInfoWrapper(request2);

        DispatchRequest request3 = new DispatchRequest(retryTopic, queueId, 3 * msgSize, msgSize, 0,
            System.currentTimeMillis(), 0, null, null, 0, 0, null);
        messageStore.getQueueStore().putMessagePositionInfoWrapper(request3);

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            ConsumeQueueInterface liteTopicFileCQ = consumeQueueStore.getConsumeQueue(liteTopic, queueId);
            ConsumeQueueInterface liteTopicRocksdbCQ = rocksDBConsumeQueueStore.getConsumeQueue(liteTopic, queueId);
            assertEquals(1L, liteTopicFileCQ.getMaxOffsetInQueue());
            assertEquals(1L, liteTopicRocksdbCQ.getMaxOffsetInQueue());

            ConsumeQueueInterface normalTopicFileCQ = consumeQueueStore.getConsumeQueue(normalTopic, queueId);
            ConsumeQueueInterface normalTopicRocksdbCQ = rocksDBConsumeQueueStore.getConsumeQueue(normalTopic, queueId);
            assertEquals(1L, normalTopicFileCQ.getMaxOffsetInQueue());
            assertEquals(0L, normalTopicRocksdbCQ.getMaxOffsetInQueue());

            ConsumeQueueInterface retryTopicFileCQ = consumeQueueStore.getConsumeQueue(retryTopic, queueId);
            ConsumeQueueInterface retryTopicRocksdbCQ = rocksDBConsumeQueueStore.getConsumeQueue(retryTopic, queueId);
            assertEquals(1L, retryTopicFileCQ.getMaxOffsetInQueue());
            assertEquals(0L, retryTopicRocksdbCQ.getMaxOffsetInQueue());
        });
    }
}
