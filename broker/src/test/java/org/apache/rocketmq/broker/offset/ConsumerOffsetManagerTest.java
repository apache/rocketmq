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
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.lite.LiteUtil;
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
    public void liteTopicOffsetsAreInlinedOnEveryWritePath() {
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        String group = "Group";

        consumerOffsetManager.commitOffset("client", group, lmqTopic, 0, 100L);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + group))
            .isInstanceOf(SingleQueueOffsetMap.class);

        consumerOffsetManager.assignResetOffset(lmqTopic, group, 0, 200L);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + group))
            .isInstanceOf(SingleQueueOffsetMap.class);

        consumerOffsetManager.cloneOffset(group, "ClonedGroup", lmqTopic);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + "ClonedGroup"))
            .isInstanceOf(SingleQueueOffsetMap.class);

        consumerOffsetManager.commitOffset("client", group, "OrdinaryTopic", 0, 100L);
        assertThat(consumerOffsetManager.getOffsetTable().get("OrdinaryTopic" + TOPIC_GROUP_SEPARATOR + group))
            .isNotInstanceOf(SingleQueueOffsetMap.class);
    }

    @Test
    public void liteTopicOffsetsStayInlinedAfterTableInjectionAndMerge() {
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        String group = "Group";

        // A deserialized table is a plain ConcurrentHashMap, so injection has to normalize it.
        ConcurrentMap<String, ConcurrentMap<Integer, Long>> deserialized = new ConcurrentHashMap<>();
        ConcurrentMap<Integer, Long> loadedOffsets = new ConcurrentHashMap<>();
        loadedOffsets.put(0, 100L);
        deserialized.put(lmqTopic + TOPIC_GROUP_SEPARATOR + group, loadedOffsets);
        consumerOffsetManager.setOffsetTable(deserialized);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + group))
            .isInstanceOf(SingleQueueOffsetMap.class);

        // Keys created after the table was injected are inlined as well.
        consumerOffsetManager.commitOffset("client", group, lmqTopic + "-new", 0, 300L);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + "-new" + TOPIC_GROUP_SEPARATOR + group))
            .isInstanceOf(SingleQueueOffsetMap.class);

        // Externally supplied offsets, e.g. slave synchronization, are inlined on the way in.
        ConcurrentMap<String, ConcurrentMap<Integer, Long>> external = new ConcurrentHashMap<>();
        ConcurrentMap<Integer, Long> externalOffsets = new ConcurrentHashMap<>();
        externalOffsets.put(0, 400L);
        external.put(lmqTopic + TOPIC_GROUP_SEPARATOR + "SyncedGroup", externalOffsets);
        consumerOffsetManager.mergeOffsetTable(external);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + "SyncedGroup"))
            .isInstanceOf(SingleQueueOffsetMap.class);
    }

    @Test
    public void ordinaryTopicWithLmqPrefixKeepsMultiQueueOffsets() {
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        String topic = MixAll.LMQ_PREFIX + "ordinary";
        String group = "Group";
        String key = topic + TOPIC_GROUP_SEPARATOR + group;

        consumerOffsetManager.commitOffset("client", group, topic, 0, 100L);
        assertThat(consumerOffsetManager.getOffsetTable().get(key)).isNotInstanceOf(SingleQueueOffsetMap.class);
        consumerOffsetManager.setOffsetTable(consumerOffsetManager.getOffsetTable());
        consumerOffsetManager.commitOffset("client", group, topic, 1, 200L);
        consumerOffsetManager.assignResetOffset(topic, group, 1, 150L);

        assertThat(consumerOffsetManager.queryOffset(group, topic)).containsEntry(0, 100L).containsEntry(1, 150L);
        assertThat(consumerOffsetManager.hasOffsetReset(topic, group, 1)).isTrue();
    }

    @Test
    public void multiQueueLiteTopicContainerIsKeptOnInjection() {
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        ConcurrentMap<String, ConcurrentMap<Integer, Long>> deserialized = new ConcurrentHashMap<>();
        ConcurrentMap<Integer, Long> loadedOffsets = new ConcurrentHashMap<>();
        loadedOffsets.put(0, 100L);
        loadedOffsets.put(1, 200L);
        deserialized.put(lmqTopic + TOPIC_GROUP_SEPARATOR + "Group", loadedOffsets);

        consumerOffsetManager.setOffsetTable(deserialized);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + "Group"))
            .isNotInstanceOf(SingleQueueOffsetMap.class);
    }

    @Test
    public void keyShapeDecidesInliningWithoutSlicingTheTopic() {
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        String groupWithSeparator = lmqTopic + TOPIC_GROUP_SEPARATOR + "group" + TOPIC_GROUP_SEPARATOR + "suffix";
        String lmqKeyWithoutSeparator = LiteUtil.toLmqName("parent", "no-separator");

        ConcurrentMap<String, ConcurrentMap<Integer, Long>> deserialized = new ConcurrentHashMap<>();
        ConcurrentMap<Integer, Long> offsets = new ConcurrentHashMap<>();
        offsets.put(0, 100L);
        deserialized.put(groupWithSeparator, offsets);
        ConcurrentMap<Integer, Long> offsetsWithoutSeparator = new ConcurrentHashMap<>();
        offsetsWithoutSeparator.put(0, 100L);
        deserialized.put(lmqKeyWithoutSeparator, offsetsWithoutSeparator);

        consumerOffsetManager.setOffsetTable(deserialized);

        assertThat(consumerOffsetManager.getOffsetTable().get(groupWithSeparator))
            .isInstanceOf(SingleQueueOffsetMap.class);
        assertThat(consumerOffsetManager.getOffsetTable().get(lmqKeyWithoutSeparator))
            .isNotInstanceOf(SingleQueueOffsetMap.class);
    }

    @Test
    public void resetOffsetOnNonZeroLiteTopicQueueLeavesNoState() {
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        String group = "Group";
        String key = lmqTopic + TOPIC_GROUP_SEPARATOR + group;

        consumerOffsetManager.assignResetOffset(lmqTopic, group, 1, 200L);

        assertThat(consumerOffsetManager.hasOffsetReset(lmqTopic, group, 1)).isFalse();
        assertThat(consumerOffsetManager.getOffsetTable()).doesNotContainKey(key);
    }

    @Test
    public void containerHoldingAnUnstorableOffsetIsKeptOnInjection() {
        String lmqTopic = LiteUtil.toLmqName("parent", "channel");
        String key = lmqTopic + TOPIC_GROUP_SEPARATOR + "Group";
        ConcurrentMap<Integer, Long> loadedOffsets = new ConcurrentHashMap<>();
        loadedOffsets.put(0, Long.MIN_VALUE);

        ConcurrentMap<String, ConcurrentMap<Integer, Long>> deserialized = new ConcurrentHashMap<>();
        deserialized.put(key, loadedOffsets);
        consumerOffsetManager.setOffsetTable(deserialized);

        assertThat(consumerOffsetManager.getOffsetTable().get(key))
            .isNotInstanceOf(SingleQueueOffsetMap.class);
        assertThat(consumerOffsetManager.getOffsetTable().get(key)).containsEntry(0, Long.MIN_VALUE);

        // A container that cannot be inlined must not stop the remaining keys from being merged.
        ConcurrentMap<Integer, Long> otherOffsets = new ConcurrentHashMap<>();
        otherOffsets.put(0, 400L);
        ConcurrentMap<String, ConcurrentMap<Integer, Long>> external = new ConcurrentHashMap<>();
        external.put(key, loadedOffsets);
        external.put(lmqTopic + TOPIC_GROUP_SEPARATOR + "SyncedGroup", otherOffsets);
        consumerOffsetManager.mergeOffsetTable(external);

        assertThat(consumerOffsetManager.getOffsetTable().get(lmqTopic + TOPIC_GROUP_SEPARATOR + "SyncedGroup"))
            .isInstanceOf(SingleQueueOffsetMap.class);
    }
}
