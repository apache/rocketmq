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

package org.apache.rocketmq.broker.offset;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.apache.rocketmq.broker.offset.ConsumerOffsetManager.TOPIC_GROUP_SEPARATOR;
import static org.assertj.core.api.Assertions.assertThat;

public class ConsumerOffsetManagerTest {

    private static final String KEY = "FooBar@FooBarGroup";

    private static final long TIMEOUT_SECONDS = 10;

    private BrokerController brokerController;

    private ConsumerOffsetManager consumerOffsetManager;

    @Before
    @SuppressWarnings("DoubleBraceInitialization")
    public void init() {
        brokerController = Mockito.mock(BrokerController.class);
        consumerOffsetManager = new ConsumerOffsetManager(brokerController);

        MessageStoreConfig messageStoreConfig = new MessageStoreConfig();
        Mockito.when(brokerController.getMessageStoreConfig()).thenReturn(messageStoreConfig);

        ConcurrentHashMap<String, ConcurrentMap<Integer, Long>> offsetTable = new ConcurrentHashMap<>(512);
        offsetTable.put(KEY,new ConcurrentHashMap<Integer, Long>() {{
                put(1,2L);
                put(2,3L);
            }});
        consumerOffsetManager.setOffsetTable(offsetTable);
    }

    @Test
    public void cleanOffsetByTopic_NotExist() {
        consumerOffsetManager.cleanOffsetByTopic("InvalidTopic");
        assertThat(consumerOffsetManager.getOffsetTable().containsKey(KEY)).isTrue();
    }

    @Test
    public void cleanOffsetByTopic_Exist() {
        consumerOffsetManager.cleanOffsetByTopic("FooBar");
        assertThat(!consumerOffsetManager.getOffsetTable().containsKey(KEY)).isTrue();
    }

    @Test
    public void removeOffsetByGroupTest() {
        String topic = "TopicName";
        String group = "GroupName";
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        consumerOffsetManager.commitOffset("Commit", group, topic, 0, 100);
        consumerOffsetManager.assignResetOffset(topic, group, 0, 100);
        consumerOffsetManager.commitPullOffset("Pull", group, topic, 0, 100);
        consumerOffsetManager.removeOffset(group);
        Assert.assertFalse(consumerOffsetManager.getOffsetTable().containsKey(topic + TOPIC_GROUP_SEPARATOR + group));

        consumerOffsetManager.commitPullOffset("Pull", group, topic, 0, 100);
        consumerOffsetManager.clearPullOffset(group, topic);
        Assert.assertEquals(-1L, consumerOffsetManager.queryPullOffset(group, topic, 0));
    }

    @Test
    public void testOffsetPersistInMemory() {
        ConcurrentMap<String, ConcurrentMap<Integer, Long>> offsetTable = consumerOffsetManager.getOffsetTable();
        ConcurrentMap<Integer, Long> table = new ConcurrentHashMap<>();
        table.put(0, 1L);
        table.put(1, 3L);
        String group = "G1";
        offsetTable.put(group, table);

        consumerOffsetManager.persist();
        ConsumerOffsetManager manager = new ConsumerOffsetManager(brokerController);
        manager.load();

        ConcurrentMap<Integer, Long> offsetTableLoaded = manager.getOffsetTable().get(group);
        Assert.assertEquals(table, offsetTableLoaded);
    }

    @Test
    public void testEraseResetOffset() {
        String topic = "Topic";
        String group = "Group";
        String key = topic + TOPIC_GROUP_SEPARATOR + group;
        consumerOffsetManager.assignResetOffset(topic, group, 0, 100L);
        consumerOffsetManager.assignResetOffset(topic, group, 1, 200L);

        Assert.assertTrue(consumerOffsetManager.hasOffsetReset(topic, group, 0));
        Assert.assertTrue(consumerOffsetManager.hasOffsetReset(topic, group, 1));

        consumerOffsetManager.eraseResetOffset(topic, group, 0);
        Assert.assertFalse(consumerOffsetManager.hasOffsetReset(topic, group, 0));
        Assert.assertTrue(consumerOffsetManager.hasOffsetReset(topic, group, 1));
        Assert.assertTrue(consumerOffsetManager.resetOffsetTable.containsKey(key));

        consumerOffsetManager.eraseResetOffset(topic, group, 1);
        Assert.assertFalse(consumerOffsetManager.hasOffsetReset(topic, group, 1));
        Assert.assertFalse(consumerOffsetManager.resetOffsetTable.containsKey(key));
    }

    @Test
    public void testQueryMinOffsetInAllGroupPreservesFilteredGroups() {
        MessageStore messageStore = Mockito.mock(MessageStore.class);
        Mockito.when(brokerController.getMessageStore()).thenReturn(messageStore);
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        Mockito.when(messageStore.getMinOffsetInQueue(Mockito.anyString(), Mockito.anyInt())).thenReturn(0L);

        AtomicInteger removeHookCalls = new AtomicInteger(0);
        ConsumerOffsetManager manager = new ConsumerOffsetManager(brokerController) {
            @Override
            public void removeConsumerOffset(String topicAtGroup) {
                removeHookCalls.incrementAndGet();
            }
        };

        manager.commitOffset("127.0.0.1", "GroupKeep1", "TopicA", 0, 50L);
        manager.commitOffset("127.0.0.1", "GroupKeep1", "TopicA", 1, 80L);
        manager.commitOffset("127.0.0.1", "GroupKeep2", "TopicA", 0, 30L);
        manager.commitOffset("127.0.0.1", "GroupKeep2", "TopicA", 1, 120L);
        manager.commitOffset("127.0.0.1", "GroupFiltered1", "TopicA", 0, 10L);
        manager.commitOffset("127.0.0.1", "GroupFiltered1", "TopicA", 1, 10L);
        manager.commitOffset("127.0.0.1", "GroupFiltered2", "TopicA", 0, 5L);
        manager.commitOffset("127.0.0.1", "GroupFiltered2", "TopicA", 1, 5L);
        manager.commitOffset("127.0.0.1", "GroupFiltered1", "TopicB", 0, 99L);

        ConcurrentMap<Integer, Long> malformedEntry = new ConcurrentHashMap<>();
        malformedEntry.put(0, 1L);
        manager.getOffsetTable().put("MalformedKeyWithoutSeparator", malformedEntry);

        Map<Integer, Long> minOffsets = manager.queryMinOffsetInAllGroup("TopicA", "GroupFiltered1,GroupFiltered2");
        assertThat(minOffsets).containsEntry(0, 30L).containsEntry(1, 80L);
        assertThat(removeHookCalls.get()).isEqualTo(0);

        assertThat(manager.queryOffset("GroupFiltered1", "TopicA", 0)).isEqualTo(10L);
        assertThat(manager.queryOffset("GroupFiltered1", "TopicA", 1)).isEqualTo(10L);
        assertThat(manager.queryOffset("GroupFiltered2", "TopicA", 0)).isEqualTo(5L);
        assertThat(manager.queryOffset("GroupFiltered1", "TopicB", 0)).isEqualTo(99L);
        assertThat(manager.getOffsetTable()).containsKey("MalformedKeyWithoutSeparator");

        Map<Integer, Long> unfilteredMinOffsets = manager.queryMinOffsetInAllGroup("TopicA", "");
        assertThat(unfilteredMinOffsets).containsEntry(0, 5L).containsEntry(1, 5L);
    }

    @Test
    public void testConcurrentFirstCommitsPreserveAllQueuesDuringJsonRoundTrip() throws Exception {
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        String topic = "ConcurrentTopic";
        String group = "ConcurrentGroup";
        String key = topic + TOPIC_GROUP_SEPARATOR + group;
        FirstReadBarrierMap offsetTable = new FirstReadBarrierMap(key);
        consumerOffsetManager.setOffsetTable(offsetTable);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> firstCommit = executor.submit(
                () -> consumerOffsetManager.commitOffset("ClientA", group, topic, 0, 100L));
            Future<?> secondCommit = executor.submit(
                () -> consumerOffsetManager.commitOffset("ClientB", group, topic, 1, 200L));

            firstCommit.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            secondCommit.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            offsetTable.releaseReaders();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }

        assertOffsets(offsetTable.get(key));

        ConsumerOffsetManager decodedManager = new ConsumerOffsetManager(brokerController);
        decodedManager.decode(consumerOffsetManager.encode());
        assertOffsets(decodedManager.getOffsetTable().get(key));
    }

    private static void assertOffsets(ConcurrentMap<Integer, Long> offsets) {
        Assert.assertNotNull(offsets);
        Assert.assertEquals(2, offsets.size());
        Assert.assertEquals(Long.valueOf(100L), offsets.get(0));
        Assert.assertEquals(Long.valueOf(200L), offsets.get(1));
    }

    private static class FirstReadBarrierMap
        extends ConcurrentHashMap<String, ConcurrentMap<Integer, Long>> {
        private final String targetKey;
        private final AtomicInteger targetReads = new AtomicInteger();
        private final CountDownLatch firstReads = new CountDownLatch(2);

        FirstReadBarrierMap(String targetKey) {
            this.targetKey = targetKey;
        }

        @Override
        public ConcurrentMap<Integer, Long> get(Object key) {
            ConcurrentMap<Integer, Long> storedValue = super.get(key);
            if (targetKey.equals(key) && targetReads.getAndIncrement() < 2) {
                firstReads.countDown();
                try {
                    Assert.assertTrue("Timed out waiting for both initial reads",
                        firstReads.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
            return storedValue;
        }

        void releaseReaders() {
            while (firstReads.getCount() > 0) {
                firstReads.countDown();
            }
        }
    }
}
