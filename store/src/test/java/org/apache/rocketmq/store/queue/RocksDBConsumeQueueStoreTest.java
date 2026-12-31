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
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.attribute.CQType;
import org.apache.rocketmq.common.config.AbstractRocksDBStorage;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.DispatchRequest;
import org.apache.rocketmq.store.LmqDispatch;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.StoreType;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.config.StorePathConfigHelper;
import org.apache.rocketmq.store.exception.ConsumeQueueException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertThrows;

public class RocksDBConsumeQueueStoreTest extends QueueTestBase {

    private MessageStore messageStore;
    private ConcurrentMap<String, TopicConfig> topicConfigTableMap;

    @Before
    public void init() throws Exception {
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setStoreType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        storeConfig.setEnableCompaction(false);
        storeConfig.setEnableLmq(true);
        storeConfig.setEnableMultiDispatch(true);
        this.topicConfigTableMap = new ConcurrentHashMap<>();
        messageStore = createMessageStore(null, false, topicConfigTableMap, storeConfig);
        messageStore.load();
        messageStore.start();
    }

    @After
    public void destroy() {
        messageStore.shutdown();
        messageStore.destroy();
    }

    @Test
    public void testStorePath_correctConfig() {
        String root = messageStore.getMessageStoreConfig().getStorePathRootDir();
        String originalPath = StorePathConfigHelper.getStorePathConsumeQueue(root);
        File dir = new File(originalPath);
        File checkFile = new File(StorePathConfigHelper.getStorePathRocksDBConsumeQueue(root) + File.separator + "CURRENT");
        assertTrue(dir.exists() || !checkFile.isFile());
    }

    @Test
    public void testStorePath_incompatibleConfig() throws Exception {
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setStoreType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        storeConfig.setUseSeparateStorePathForRocksdbCQ(true);
        storeConfig.setEnableCompaction(false);
        this.topicConfigTableMap = new ConcurrentHashMap<>();

        String root = createBaseDir();
        makeSureFileExists(StorePathConfigHelper.getStorePathConsumeQueue(root) + File.separator + "CURRENT");
        IllegalStateException exception = assertThrows(IllegalStateException.class, () ->
            createMessageStore(root, false, topicConfigTableMap, storeConfig)
        );
        assertTrue(exception.getMessage().contains("incompatible config"));

        storeConfig.setUseSeparateStorePathForRocksdbCQ(false);
        String root2 = createBaseDir();
        makeSureFileExists(StorePathConfigHelper.getStorePathRocksDBConsumeQueue(root2) + File.separator + "CURRENT");
        exception = assertThrows(IllegalStateException.class, () ->
            createMessageStore(root2, false, topicConfigTableMap, storeConfig)
        );
        assertTrue(exception.getMessage().contains("incompatible config"));
    }

    @Test
    public void testFindOrCreateConsumeQueue() {
        String topic = "test-topic-" + UUID.randomUUID();
        ConsumeQueueInterface cq = messageStore.getQueueStore().findOrCreateConsumeQueue(topic, 0);
        assertNotNull(cq);
        assertEquals(CQType.RocksDBCQ, cq.getCQType());
        assertNotSame(cq, messageStore.getQueueStore().findOrCreateConsumeQueue(topic, 0));
        assertNull(messageStore.getQueueStore().getConsumeQueueTable().get(topic));
    }

    @Test
    public void testFindOrCreateConsumeQueueDoesNotCache() {
        ConsumeQueueStoreInterface store = messageStore.getQueueStore();
        int initialSize = store.getConsumeQueueTable().size();
        for (int i = 0; i < 256; i++) {
            boolean lmq = i % 2 == 0;
            String topic = lmq ? MixAll.LMQ_PREFIX + UUID.randomUUID() : "test-topic-" + UUID.randomUUID();
            int queueId = lmq ? MixAll.LMQ_QUEUE_ID : i;
            ConsumeQueueInterface cq = store.findOrCreateConsumeQueue(topic, queueId);
            assertEquals(CQType.RocksDBCQ, cq.getCQType());
            assertEquals(topic, cq.getTopic());
            assertEquals(queueId, cq.getQueueId());
            assertNotSame(cq, store.getConsumeQueue(topic, queueId));
            assertNull(store.getConsumeQueueTable().get(topic));
        }
        assertEquals(initialSize, store.getConsumeQueueTable().size());
    }

    @Test
    public void testPutMessagePositionInfoWrapper_basic() throws Exception {
        String topic = "test-topic-" + UUID.randomUUID();
        int msgNum = 10;
        int msgSize = 100;
        int queueId = 0;

        for (int i = 0; i < msgNum; i++) {
            DispatchRequest request = new DispatchRequest(topic, queueId, (long) i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, "key", "uk", 0, 0, null);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        await().atMost(5, SECONDS).untilAsserted(() ->
            assertEquals(msgNum, store.getMaxOffsetInQueue(topic, queueId))
        );
    }

    @Test
    public void testPutMessagePositionInfoWrapper_lmq() throws Exception {
        String topic = "test-topic-" + UUID.randomUUID();
        int msgNum = 10;
        int msgSize = 100;
        int queueId = 0;

        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        for (int i = 0; i < msgNum; i++) {
            Map<String, String> propertyMap = new HashMap<>();
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_QUEUE_OFFSET, String.valueOf(i));
            DispatchRequest request = new DispatchRequest(topic, queueId, (long) i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, "key", "uk", 0, 0, propertyMap);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        await().atMost(5, SECONDS).untilAsserted(() -> {
            assertEquals(msgNum, store.getMaxOffsetInQueue(topic, queueId));
            assertTrue(store.isLmqExist(lmqName));
            assertEquals(msgNum, store.getMaxOffsetInQueue(lmqName, MixAll.LMQ_QUEUE_ID));
        });

        ConsumeQueueInterface cq = store.getConsumeQueue(lmqName, MixAll.LMQ_QUEUE_ID);
        ReferredIterator<CqUnit> iterator = cq.iterateFrom(0, msgNum);
        assertNotNull(iterator);
        try {
            ConsumeQueueInterface another = store.getConsumeQueue(lmqName, MixAll.LMQ_QUEUE_ID);
            assertNotSame(cq, another);
            for (int i = 0; i < msgNum; i++) {
                assertTrue(iterator.hasNext());
                CqUnit unit = iterator.next();
                assertNotNull(unit);
                assertEquals(i, unit.getQueueOffset());
                assertEquals((long) i * msgSize, unit.getPos());
                assertEquals(unit.getPos(), another.get(i).getPos());
            }
            assertFalse(iterator.hasNext());
        } finally {
            iterator.release();
        }
        assertNull(store.getConsumeQueueTable().get(lmqName));
    }

    @Test
    public void testForEachQueueKeyCoversNormalTopicAndLmq() throws Exception {
        String topic = "test-topic-" + UUID.randomUUID();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        int msgNum = 3;
        int msgSize = 100;
        int queueId = 0;

        for (int i = 0; i < msgNum; i++) {
            Map<String, String> propertyMap = new HashMap<>();
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
            propertyMap.put(MessageConst.PROPERTY_INNER_MULTI_QUEUE_OFFSET, String.valueOf(i));
            DispatchRequest request = new DispatchRequest(topic, queueId, (long) i * msgSize, msgSize, i,
                System.currentTimeMillis(), i, "key", "uk", 0, 0, propertyMap);
            messageStore.getQueueStore().putMessagePositionInfoWrapper(request);
        }

        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        await().atMost(5, SECONDS).untilAsserted(() -> {
            assertEquals(msgNum, store.getMaxOffsetInQueue(lmqName, MixAll.LMQ_QUEUE_ID));
            Set<String> visited = new HashSet<>();
            store.forEachQueueKey((queueTopic, qId) -> {
                visited.add(queueTopic + "-" + qId);
                return true;
            });
            assertTrue(visited.contains(topic + "-" + queueId));
            assertTrue(visited.contains(lmqName + "-" + MixAll.LMQ_QUEUE_ID));
            // no consumeQueue object is kept resident
            assertTrue(store.getConsumeQueueTable().isEmpty());
        });

        // the heap cache is dropped on purpose: the enumeration must still report every queue of the offset CF
        clearHeapOffsets(offsetTableOf(store));

        Set<String> visited = new HashSet<>();
        store.forEachQueueKey((queueTopic, qId) -> {
            visited.add(queueTopic + "-" + qId);
            return true;
        });
        assertTrue(visited.contains(topic + "-" + queueId));
        assertTrue(visited.contains(lmqName + "-" + MixAll.LMQ_QUEUE_ID));
    }

    @Test
    public void testDeleteLmqWithoutPersistedQueueKeepsProductionOffset() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        assertEquals(0, store.getLmqQueueOffset(lmqName, 0));
        store.increaseLmqOffset(lmqName, 0, (short) 1);
        assertEquals(1, store.getLmqQueueOffset(lmqName, 0));

        // nothing in the offset column family to delete, so the production offset must be kept
        assertFalse(store.deleteTopic(lmqName));
        assertEquals(1, store.getLmqQueueOffset(lmqName, 0));
        assertNull(store.getConsumeQueueTable().get(lmqName));
    }

    @Test
    public void testCleanDirtyDropsTheProductionOffset() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String topic = "test-topic-" + UUID.randomUUID();

        // two real messages reach both the offset column family and the production offset
        for (int i = 0; i < 2; i++) {
            MessageExtBrokerInner msg = buildMessage(topic, -1);
            assertEquals(org.apache.rocketmq.store.PutMessageStatus.PUT_OK,
                messageStore.putMessage(msg).getPutMessageStatus());
        }
        await().atMost(5, SECONDS).until(fullyDispatched(messageStore));
        assertEquals(2L, store.getMaxOffsetInQueue(topic, 0));
        assertEquals(Long.valueOf(2L), store.queueOffsetOperator.getTopicQueueNextOffset(topic + "-0"));

        // the topic is gone from the configs, so the background cleanup takes its queues as dirty
        topicConfigTableMap.remove(topic);
        cleanDirty(store, topicConfigTableMap.keySet());

        // the queues are gone and so is the production offset, otherwise a recreated topic would start from 2
        assertEquals(0L, store.getMaxOffsetInQueue(topic, 0));
        assertNull(store.queueOffsetOperator.getTopicQueueNextOffset(topic + "-0"));
    }

    private void cleanDirty(RocksDBConsumeQueueStore store, Set<String> existTopicSet) throws Exception {
        Method method = RocksDBConsumeQueueStore.class.getDeclaredMethod("cleanDirty", Set.class);
        method.setAccessible(true);
        method.invoke(store, existTopicSet);
    }

    @Test
    public void testCleanDirtySkipsTheRecreatedTopic() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String topic = "test-topic-" + UUID.randomUUID();
        topicConfigTableMap.put(topic, new TopicConfig(topic));

        for (int i = 0; i < 2; i++) {
            MessageExtBrokerInner msg = buildMessage(topic, -1);
            assertEquals(org.apache.rocketmq.store.PutMessageStatus.PUT_OK,
                messageStore.putMessage(msg).getPutMessageStatus());
        }
        await().atMost(5, SECONDS).until(fullyDispatched(messageStore));
        assertEquals(2L, store.getMaxOffsetInQueue(topic, 0));

        // the scan still takes the topic as dirty, the configs already hold it again
        Set<String> scanned = new HashSet<>(topicConfigTableMap.keySet());
        scanned.remove(topic);
        cleanDirty(store, scanned);

        // a recreated topic keeps its queues and its production offset, the commitlog does not replay them
        assertEquals(2L, store.getMaxOffsetInQueue(topic, 0));
        assertEquals(Long.valueOf(2L), store.queueOffsetOperator.getTopicQueueNextOffset(topic + "-0"));
    }

    @Test
    public void testReadMissLeavesNoHeapEntry() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();

        // reading the max offset of a never-dispatched queue leaves nothing behind in the heap cache
        assertEquals(0, store.getMaxOffsetInQueue(lmqName, 0));
        assertNull(store.getHeapMaxCqOffsetTable().get(lmqName + "-0"));
        assertFalse(store.isLmqExist(lmqName));
        assertEquals(0, store.getLmqNum());

        assertFalse(store.deleteTopic(lmqName));
        assertFalse(store.isLmqExist(lmqName));
    }

    @Test
    public void testPersistedEmptyQueueIsNeitherEnumeratedNorCounted() throws Exception {
        String root = messageStore.getMessageStoreConfig().getStorePathRootDir();
        String topic = "test-topic-" + UUID.randomUUID();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();

        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        // a queue initialized to an empty state persists a max offset of -1
        store.updateCqOffset(lmqName, 0, 0L, -1L, true);
        assertEmptyQueueLeavesNoTrace(store, lmqName);

        // the same holds once the persisted state is loaded instead of written
        messageStore.shutdown();
        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setStoreType(StoreType.DEFAULT_ROCKSDB.getStoreType());
        storeConfig.setEnableCompaction(false);
        storeConfig.setEnableLmq(true);
        storeConfig.setEnableMultiDispatch(true);
        messageStore = createMessageStore(root, false, topicConfigTableMap, storeConfig);
        messageStore.load();
        messageStore.start();

        store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        assertEmptyQueueLeavesNoTrace(store, lmqName);

        // the first real dispatch turns it into a queue
        putLmqMessage(topic, lmqName);
        assertTrue(store.isLmqExist(lmqName));
        assertEquals(1, store.getLmqNum());
        assertEquals(1L, store.getMaxOffsetInQueue(lmqName, 0));

        // and the deletion takes it out again
        assertTrue(store.deleteTopic(lmqName));
        assertFalse(store.isLmqExist(lmqName));
        assertEquals(0, store.getLmqNum());
    }

    private void assertEmptyQueueLeavesNoTrace(RocksDBConsumeQueueStore store, String lmqName) throws Exception {
        assertNull(store.getHeapMaxCqOffsetTable().get(lmqName + "-0"));
        assertFalse(store.isLmqExist(lmqName));
        assertEquals(0, store.getLmqNum());
        assertEquals(0L, store.getMaxOffsetInQueue(lmqName, 0));
    }

    @Test
    public void testDeleteAndRecreateLmqWithoutCachedQueue() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String topic = "test-topic-" + UUID.randomUUID();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();
        putLmqMessage(topic, lmqName);
        CqUnit oldUnit = store.getConsumeQueue(lmqName, 0).get(0);
        assertNotNull(oldUnit);
        assertTrue(store.deleteTopic(lmqName));

        putLmqMessage(topic, lmqName);
        ConsumeQueueInterface cq = store.getConsumeQueue(lmqName, 0);
        assertEquals(1, cq.getMaxOffsetInQueue());
        assertEquals(0, cq.get(0).getQueueOffset());
        assertTrue(cq.get(0).getPos() > oldUnit.getPos());
        assertNull(store.get(lmqName, 0, 1));
        assertEquals(1, store.getLmqNum());
        assertNull(store.getConsumeQueueTable().get(lmqName));
    }

    private void putLmqMessage(String topic, String lmqName) throws Exception {
        MessageExtBrokerInner msg = buildMessage(topic, -1);
        MessageAccessor.putProperty(msg, MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
        LmqDispatch.wrapLmqDispatch(messageStore, msg);
        assertEquals(org.apache.rocketmq.store.PutMessageStatus.PUT_OK,
            messageStore.putMessage(msg).getPutMessageStatus());
        await().atMost(5, SECONDS).until(fullyDispatched(messageStore));
    }

    private RocksDBConsumeQueueOffsetTable offsetTableOf(RocksDBConsumeQueueStore store) throws Exception {
        Field field = RocksDBConsumeQueueStore.class.getDeclaredField("rocksDBConsumeQueueOffsetTable");
        field.setAccessible(true);
        return (RocksDBConsumeQueueOffsetTable) field.get(store);
    }

    private AbstractRocksDBStorage storageOf(RocksDBConsumeQueueStore store) throws Exception {
        Field field = RocksDBConsumeQueueStore.class.getDeclaredField("rocksDBStorage");
        field.setAccessible(true);
        return (AbstractRocksDBStorage) field.get(store);
    }

    private void clearHeapOffsets(RocksDBConsumeQueueOffsetTable offsetTable) throws Exception {
        for (String name : new String[] {"topicQueueMinOffset", "topicQueueMaxCqOffset"}) {
            Field field = RocksDBConsumeQueueOffsetTable.class.getDeclaredField(name);
            field.setAccessible(true);
            ((Map<?, ?>) field.get(offsetTable)).clear();
        }
    }

    @Test
    public void testGetMaxOffset_emptyQueue() throws ConsumeQueueException {
        String topic = "test-topic-" + UUID.randomUUID();
        long maxOffset = messageStore.getQueueStore().getMaxOffset(topic, 0);
        assertEquals(0L, maxOffset);
    }

    @Test
    public void testGetMinOffsetInQueue_emptyQueue() throws Exception {
        String topic = "test-topic-" + UUID.randomUUID();
        long minOffset = messageStore.getQueueStore().getMinOffsetInQueue(topic, 0);
        assertEquals(0L, minOffset);
    }

    @Test
    public void testDeleteTopic() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String topic = "test-topic-" + UUID.randomUUID();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();

        MessageExtBrokerInner msg = buildMessage(topic, -1);
        MessageAccessor.putProperty(msg, MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
        LmqDispatch.wrapLmqDispatch(messageStore, msg);
        messageStore.putMessage(msg);

        await().atMost(5, SECONDS).until(fullyDispatched(messageStore));
        assertEquals(1, store.getLmqNum());
        assertEquals(1, store.getMaxOffsetInQueue(topic, 0));
        assertEquals(1, store.getMaxOffsetInQueue(lmqName, 0));
        assertTrue(messageStore.getQueueStore().isLmqExist(lmqName));
        assertNotNull(store.getConsumeQueue(lmqName, 0).get(0));
        assertEquals(0, store.getMinOffsetInQueue(lmqName, 0));
        assertEquals(1, store.getLmqQueueOffset(lmqName, 0));
        assertNull(store.getConsumeQueueTable().get(lmqName));

        assertEquals(1, messageStore.deleteTopics(java.util.Collections.singleton(topic)));
        assertEquals(1, messageStore.deleteTopics(java.util.Collections.singleton(lmqName)));
        assertEquals(0, messageStore.getQueueStore().getLmqNum());
        assertFalse(messageStore.getQueueStore().isLmqExist(lmqName));
        assertNull(store.get(lmqName, 0, 0));
        assertEquals(0, store.getLmqQueueOffset(lmqName, 0));
        assertFalse(store.deleteTopic(lmqName));
        assertNull(store.getConsumeQueueTable().get(lmqName));
    }

    @Test
    public void testDeleteTopicKeepsEverythingWhenStorageIsUnavailable() throws Exception {
        RocksDBConsumeQueueStore store = (RocksDBConsumeQueueStore) messageStore.getQueueStore();
        String topic = "test-topic-" + UUID.randomUUID();

        for (int i = 0; i < 2; i++) {
            messageStore.getQueueStore().putMessagePositionInfoWrapper(new DispatchRequest(topic, 0, (long) i * 100, 100, i,
                System.currentTimeMillis(), i, "key", "uk", 0, 0, null));
        }
        await().atMost(5, SECONDS).untilAsserted(() -> assertEquals(2L, store.getMaxOffsetInQueue(topic, 0)));

        // the enumeration still reaches the offset column family, only destroyQueues refuses to run
        AbstractRocksDBStorage storage = storageOf(store);
        Field closedField = AbstractRocksDBStorage.class.getDeclaredField("closed");
        closedField.setAccessible(true);
        try {
            closedField.setBoolean(storage, true);

            // the failure is reported instead of silently succeeding
            assertFalse(store.deleteTopic(topic));
        } finally {
            closedField.setBoolean(storage, false);
        }

        // neither the offset column family nor the heap caches are dropped
        assertEquals(2L, store.getMaxOffsetInQueue(topic, 0));
        Set<String> visited = new HashSet<>();
        store.forEachQueueKey((queueTopic, qId) -> {
            visited.add(queueTopic + "-" + qId);
            return true;
        });
        assertTrue(visited.contains(topic + "-0"));
    }

    @Test
    public void testGetLmqNum_reload() throws Exception {
        String topic = "test-topic-" + UUID.randomUUID();
        String lmqName = MixAll.LMQ_PREFIX + UUID.randomUUID();

        MessageExtBrokerInner msg = buildMessage(topic, -1);
        MessageAccessor.putProperty(msg, MessageConst.PROPERTY_INNER_MULTI_DISPATCH, lmqName);
        LmqDispatch.wrapLmqDispatch(messageStore, msg);
        messageStore.putMessage(msg);

        await().atMost(5, SECONDS).until(fullyDispatched(messageStore));
        assertEquals(1, messageStore.getQueueStore().getLmqNum());

        String root = messageStore.getMessageStoreConfig().getStorePathRootDir();
        MessageStoreConfig config = messageStore.getMessageStoreConfig();
        messageStore.shutdown();

        MessageStore reloadStore = createMessageStore(root, false, topicConfigTableMap, config);
        assertTrue(reloadStore.load());
        reloadStore.start();
        messageStore = reloadStore;

        assertEquals(1, reloadStore.getQueueStore().getLmqNum());
        assertTrue(reloadStore.getQueueStore().isLmqExist(lmqName));
        assertNull(reloadStore.getQueueStore().getConsumeQueueTable().get(lmqName));
        ConsumeQueueInterface cq = reloadStore.getQueueStore().getConsumeQueue(lmqName, 0);
        assertEquals(1, cq.getMaxOffsetInQueue());
        assertNotNull(cq.get(0));
        assertNull(reloadStore.getQueueStore().getConsumeQueueTable().get(lmqName));
        assertTrue(reloadStore.getQueueStore().deleteTopic(lmqName));
        assertFalse(reloadStore.getQueueStore().isLmqExist(lmqName));
        assertEquals(0, reloadStore.getQueueStore().getLmqNum());
    }
}