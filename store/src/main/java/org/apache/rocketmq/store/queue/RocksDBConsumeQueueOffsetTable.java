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

import static org.apache.rocketmq.common.config.AbstractRocksDBStorage.CTRL_1;

import io.netty.util.internal.PlatformDependent;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.Pair;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.topic.TopicValidator;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.store.ConsumeQueue;
import org.apache.rocketmq.store.DefaultMessageStore;
import org.apache.rocketmq.store.queue.offset.OffsetEntry;
import org.apache.rocketmq.store.queue.offset.OffsetEntryType;
import org.apache.rocketmq.store.rocksdb.ConsumeQueueRocksDBStorage;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;

public class RocksDBConsumeQueueOffsetTable {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.STORE_LOGGER_NAME);
    private static final Logger ERROR_LOG = LoggerFactory.getLogger(LoggerName.STORE_ERROR_LOGGER_NAME);
    private static final Logger ROCKSDB_LOG = LoggerFactory.getLogger(LoggerName.ROCKSDB_LOGGER_NAME);

    private static final byte[] MAX_BYTES = "max".getBytes(StandardCharsets.UTF_8);
    private static final byte[] MIN_BYTES = "min".getBytes(StandardCharsets.UTF_8);

    /**
     * Rocksdb ConsumeQueue's Offset unit. Format:
     *
     * <pre>
     * ┌─────────────────────────┬───────────┬───────────────────────┬───────────┬───────────┬───────────┬─────────────┐
     * │ Topic Bytes Array Size  │  CTRL_1   │   Topic Bytes Array   │  CTRL_1   │  Max(Min) │  CTRL_1   │   QueueId   │
     * │        (4 Bytes)        │ (1 Bytes) │       (n Bytes)       │ (1 Bytes) │ (3 Bytes) │ (1 Bytes) │  (4 Bytes)  │
     * ├─────────────────────────┴───────────┴───────────────────────┴───────────┴───────────┴───────────┴─────────────┤
     * │                                                    Key Unit                                                   │
     * │                                                                                                               │
     * </pre>
     *
     * <pre>
     * ┌─────────────────────────────┬────────────────────────┐
     * │  CommitLog Physical Offset  │   ConsumeQueue Offset  │
     * │        (8 Bytes)            │    (8 Bytes)           │
     * ├─────────────────────────────┴────────────────────────┤
     * │                     Value Unit                       │
     * │                                                      │
     * </pre>
     * ConsumeQueue's Offset unit. Size: CommitLog Physical Offset(8) + ConsumeQueue Offset(8) =  16 Bytes
     */
    static final int OFFSET_PHY_OFFSET = 0;
    static final int OFFSET_CQ_OFFSET = 8;
    /**
     * ┌─────────────────────────┬───────────┬───────────┬───────────┬───────────┬─────────────┐
     * │ Topic Bytes Array Size  │  CTRL_1   │  CTRL_1   │  Max(Min) │  CTRL_1   │   QueueId   │
     * │        (4 Bytes)        │ (1 Bytes) │ (1 Bytes) │ (3 Bytes) │ (1 Bytes) │  (4 Bytes)  │
     * ├─────────────────────────┴───────────┴───────────┴───────────┴───────────┴─────────────┤
     */
    public static final int OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES = 4 + 1 + 1 + 3 + 1 + 4;
    private static final int OFFSET_VALUE_LENGTH = 8 + 8;

    /**
     * ┌─────────────────────────┬───────────┬───────────┬───────────┬───────────┐
     * │ Topic Bytes Array Size  │  CTRL_1   │  CTRL_1   │  Max(Min) │  CTRL_1   │
     * │        (4 Bytes)        │ (1 Bytes) │ (1 Bytes) │ (3 Bytes) │ (1 Bytes) │
     * ├─────────────────────────┴───────────┴───────────┴───────────┴───────────┤
     */
    public static final int OFFSET_KEY_LENGTH_WITHOUT_TOPIC_QUEUE_ID_BYTES = 4 + 1 + 1 + 3 + 1;

    /**
     * We use a new system topic='CHECKPOINT_TOPIC' to record the maxPhyOffset built by CQ dispatch thread.
     *
     * @see ConsumeQueueStore#getMaxPhyOffsetInConsumeQueue(), we use it to find the maxPhyOffset built by CQ dispatch thread.
     * If we do not record the maxPhyOffset, it may take us a long time to start traversing from the head of
     * RocksDBConsumeQueueOffsetTable to find it.
     */
    private static final String MAX_PHYSICAL_OFFSET_CHECKPOINT = TopicValidator.RMQ_SYS_ROCKSDB_OFFSET_TOPIC;
    private static final byte[] MAX_PHYSICAL_OFFSET_CHECKPOINT_BYTES = MAX_PHYSICAL_OFFSET_CHECKPOINT.getBytes(StandardCharsets.UTF_8);
    private static final int INNER_CHECKPOINT_TOPIC_LEN = OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES + MAX_PHYSICAL_OFFSET_CHECKPOINT_BYTES.length;
    private static final ByteBuffer INNER_CHECKPOINT_TOPIC = ByteBuffer.allocateDirect(INNER_CHECKPOINT_TOPIC_LEN);
    private static final byte[] MAX_PHYSICAL_OFFSET_CHECKPOINT_KEY = new byte[INNER_CHECKPOINT_TOPIC_LEN];
    private final ByteBuffer maxPhyOffsetBB;

    static {
        buildOffsetKeyByteBuffer0(INNER_CHECKPOINT_TOPIC, MAX_PHYSICAL_OFFSET_CHECKPOINT_BYTES, 0, true);
        INNER_CHECKPOINT_TOPIC.position(0).limit(INNER_CHECKPOINT_TOPIC_LEN);
        INNER_CHECKPOINT_TOPIC.get(MAX_PHYSICAL_OFFSET_CHECKPOINT_KEY);
    }

    private final RocksDBConsumeQueueTable rocksDBConsumeQueueTable;
    private final ConsumeQueueRocksDBStorage rocksDBStorage;
    private final DefaultMessageStore messageStore;

    private ColumnFamilyHandle offsetCFH;

    /**
     * Although we have already put max(min) consumeQueueOffset and physicalOffset in rocksdb, we still hope to get them
     * from heap to avoid accessing rocksdb.
     *
     * @see ConsumeQueue#getMaxPhysicOffset(), maxPhysicOffset  --> topicQueueMaxCqOffset
     * @see ConsumeQueue#getMinLogicOffset(),   minLogicOffset  --> topicQueueMinOffset
     */
    private final ConcurrentMap<String/* topic-queueId */, PhyAndCQOffset> topicQueueMinOffset;
    private final ConcurrentMap<String/* topic-queueId */, Long> topicQueueMaxCqOffset;
    private final AtomicInteger lmqCounter = new AtomicInteger(0);

    public RocksDBConsumeQueueOffsetTable(RocksDBConsumeQueueTable rocksDBConsumeQueueTable,
        ConsumeQueueRocksDBStorage rocksDBStorage, DefaultMessageStore messageStore) {
        this.rocksDBConsumeQueueTable = rocksDBConsumeQueueTable;
        this.rocksDBStorage = rocksDBStorage;
        this.messageStore = messageStore;
        this.topicQueueMinOffset = new ConcurrentHashMap<>(1024);
        this.topicQueueMaxCqOffset = new ConcurrentHashMap<>(1024);

        this.maxPhyOffsetBB = ByteBuffer.allocateDirect(8);
    }

    public void load() {
        this.offsetCFH = this.rocksDBStorage.getOffsetCFHandle();
        loadMaxConsumeQueueOffsets();
    }

    /** The queue ids of a topic, taken from the max entries only. */
    public Set<Integer> scanAllQueueIdInTopic(String topic) throws RocksDBException {
        Set<Integer> queueIdSet = new HashSet<>();
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer byteBuffer = ByteBuffer.allocate(OFFSET_KEY_LENGTH_WITHOUT_TOPIC_QUEUE_ID_BYTES + topicBytes.length);
        byteBuffer.putInt(topicBytes.length).put(CTRL_1).put(topicBytes).put(CTRL_1).put(MAX_BYTES).put(CTRL_1);
        byteBuffer.flip();
        byte[] prefix = byteBuffer.array();
        rocksDBStorage.iterate(offsetCFH, prefix, (keyBytes, unused) -> {
            ByteBuffer keyBuffer = ByteBuffer.wrap(keyBytes);
            keyBuffer.position(prefix.length);
            int queueId = keyBuffer.getInt();
            queueIdSet.add(queueId);
        });
        return queueIdSet;
    }

    private void loadMaxConsumeQueueOffsets() {
        lmqCounter.set(0);
        Function<OffsetEntry, Boolean> predicate = entry -> entry.type == OffsetEntryType.MAXIMUM;
        Consumer<OffsetEntry> fn = entry -> {
            if (entry.offset < 0) {
                // an empty queue is neither enumerated nor counted
                return;
            }
            topicQueueMaxCqOffset.putIfAbsent(entry.topic + "-" + entry.queueId, entry.offset);
            if (MixAll.isLmq(entry.topic)) {
                lmqCounter.incrementAndGet();
            }
            log.info("LoadMaxConsumeQueueOffsets Max {}:{} --> {}|{}", entry.topic, entry.queueId, entry.offset, entry.commitLogOffset);
        };
        try {
            forEach(predicate, fn);
            log.info("lmq count from maxConsumeQueueOffset table. {}", lmqCounter.get());
        } catch (RocksDBException e) {
            log.error("Failed to maximum consume queue offset", e);
        }
    }

    /**
     * Parse the offset key at the current position of keyBuffer, see the key layout above.
     *
     * @return the topic, queueId and type of the key, null when the key is malformed and the caller must skip it
     */
    private static OffsetEntry parseOffsetKey(final ByteBuffer keyBuffer) {
        if (keyBuffer.remaining() <= OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES) {
            ROCKSDB_LOG.warn("Malformed Key/Value pair");
            return null;
        }

        int topicLength = keyBuffer.getInt();
        // the topic must exactly fill the remaining bytes, otherwise new byte[] / get() throws an unchecked exception
        if (topicLength <= 0
            || topicLength != keyBuffer.remaining() - (OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES - Integer.BYTES)) {
            ROCKSDB_LOG.warn("Malformed offset key, topicLength={}", topicLength);
            return null;
        }
        if (keyBuffer.get() != CTRL_1) {
            ROCKSDB_LOG.warn("Malformed offset key, ctrl mismatch");
            return null;
        }

        byte[] topicBytes = new byte[topicLength];
        keyBuffer.get(topicBytes);
        if (keyBuffer.get() != CTRL_1) {
            ROCKSDB_LOG.warn("Malformed offset key, ctrl mismatch");
            return null;
        }
        byte[] minMax = new byte[3];
        keyBuffer.get(minMax);
        if (keyBuffer.get() != CTRL_1) {
            ROCKSDB_LOG.warn("Malformed offset key, ctrl mismatch");
            return null;
        }
        if (keyBuffer.remaining() != Integer.BYTES) {
            ROCKSDB_LOG.warn("Malformed offset key, remaining={}", keyBuffer.remaining());
            return null;
        }

        OffsetEntry entry = new OffsetEntry();
        entry.topic = new String(topicBytes, StandardCharsets.UTF_8);
        entry.queueId = keyBuffer.getInt();
        if (Arrays.equals(minMax, MAX_BYTES)) {
            entry.type = OffsetEntryType.MAXIMUM;
        } else if (Arrays.equals(minMax, MIN_BYTES)) {
            entry.type = OffsetEntryType.MINIMUM;
        } else {
            ROCKSDB_LOG.warn("Malformed offset key, minMax={}", new String(minMax, StandardCharsets.UTF_8));
            return null;
        }
        return entry;
    }

    public void forEach(Function<OffsetEntry, Boolean> predicate, Consumer<OffsetEntry> fn) throws RocksDBException {
        try (RocksIterator iterator = this.rocksDBStorage.seekOffsetCF()) {
            if (null == iterator) {
                return;
            }

            int keyBufferCapacity = 256;
            iterator.seekToFirst();
            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(keyBufferCapacity);
            ByteBuffer valueBuffer = ByteBuffer.allocateDirect(16);
            while (iterator.isValid()) {
                // parse key buffer according to key layout
                keyBuffer.clear(); // clear position and limit before reuse
                int total = iterator.key(keyBuffer);
                if (total > keyBufferCapacity) {
                    keyBufferCapacity = total;
                    PlatformDependent.freeDirectBuffer(keyBuffer);
                    keyBuffer = ByteBuffer.allocateDirect(keyBufferCapacity);
                    continue;
                }

                OffsetEntry entry = parseOffsetKey(keyBuffer);
                if (entry == null) {
                    iterator.next();
                    continue;
                }

                // Read and parse value buffer according to value layout
                valueBuffer.clear(); // clear position and limit before reuse
                total = iterator.value(valueBuffer);
                if (total != Long.BYTES + Long.BYTES) {
                    // Skip system checkpoint topic as its value is only 8 bytes
                    iterator.next();
                    continue;
                }
                entry.commitLogOffset = valueBuffer.getLong();
                entry.offset = valueBuffer.getLong();

                if (predicate.apply(entry)) {
                    fn.accept(entry);
                }
                iterator.next();
            }
            // clean up direct buffers
            PlatformDependent.freeDirectBuffer(keyBuffer);
            PlatformDependent.freeDirectBuffer(valueBuffer);
        }
    }

    /** Enumerate the queues of the offset column family by key only. */
    public void scanQueueKeys(final BiFunction<String, Integer, Boolean> visitor) throws RocksDBException {
        if (!this.rocksDBStorage.hold()) {
            // an empty result would look like a store without queues
            throw new RocksDBException("the rocksdb storage is not available");
        }
        try (RocksIterator iterator = this.rocksDBStorage.seekOffsetCF()) {
            int keyBufferCapacity = 256;
            iterator.seekToFirst();
            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(keyBufferCapacity);
            try {
                while (iterator.isValid()) {
                    keyBuffer.clear();
                    int total = iterator.key(keyBuffer);
                    if (total > keyBufferCapacity) {
                        keyBufferCapacity = total;
                        PlatformDependent.freeDirectBuffer(keyBuffer);
                        keyBuffer = ByteBuffer.allocateDirect(keyBufferCapacity);
                        // the key did not fit, read it again with a larger buffer before advancing
                        continue;
                    }

                    OffsetEntry entry = parseOffsetKey(keyBuffer);
                    iterator.next();
                    if (entry == null) {
                        continue;
                    }

                    if (entry.type != OffsetEntryType.MAXIMUM) {
                        continue;
                    }
                    if (MAX_PHYSICAL_OFFSET_CHECKPOINT.equals(entry.topic)) {
                        // the checkpoint entry shares the max key layout but is not a queue
                        continue;
                    }
                    if (!visitor.apply(entry.topic, entry.queueId)) {
                        break;
                    }
                }
            } finally {
                PlatformDependent.freeDirectBuffer(keyBuffer);
            }
            // a failed iterator would otherwise look like a finished scan
            iterator.status();
        } finally {
            this.rocksDBStorage.release();
        }
    }

    /** Read only view of the max consume queue offset heap cache, not an enumeration source. */
    Map<String, Long> getTopicQueueMaxCqOffset() {
        return Collections.unmodifiableMap(this.topicQueueMaxCqOffset);
    }

    public void putMaxPhyAndCqOffset(final Map<ByteBuffer, Pair<ByteBuffer, DispatchEntry>> tempTopicQueueMaxOffsetMap,
        final WriteBatch writeBatch, final long maxPhyOffset) throws RocksDBException {
        for (Map.Entry<ByteBuffer, Pair<ByteBuffer, DispatchEntry>> entry : tempTopicQueueMaxOffsetMap.entrySet()) {
            writeBatch.put(this.offsetCFH, entry.getKey(), entry.getValue().getObject1());
        }

        appendMaxPhyOffset(writeBatch, maxPhyOffset);
    }

    public void putHeapMaxCqOffset(final Map<ByteBuffer, Pair<ByteBuffer, DispatchEntry>> tempTopicQueueMaxOffsetMap) {
        for (Map.Entry<ByteBuffer, Pair<ByteBuffer, DispatchEntry>> entry : tempTopicQueueMaxOffsetMap.entrySet()) {
            DispatchEntry dispatchEntry = entry.getValue().getObject2();
            String topic = new String(dispatchEntry.topic, StandardCharsets.UTF_8);
            putHeapMaxCqOffset(topic, dispatchEntry.queueId, dispatchEntry.queueOffset);
        }
    }

    /**
     * When topic is deleted, we clean up its offset info in rocksdb.
     * The heap caches are dropped before the caller commits, a failed commit leaves them inconsistent.
     *
     * @param topic
     * @param queueId
     * @throws RocksDBException
     * @deprecated use {@link #destroyOffsetInKv} plus {@link #clearHeapOffset} when the caller controls the commit.
     */
    @Deprecated
    public void destroyOffset(String topic, int queueId, WriteBatch writeBatch) throws RocksDBException {
        destroyOffsetInKv(topic, queueId, writeBatch);
        clearHeapOffset(topic, queueId);
    }

    /** Add the offset column family deletions of a queue to the batch, {@link #clearHeapOffset} follows the commit. */
    void destroyOffsetInKv(String topic, int queueId, WriteBatch writeBatch) throws RocksDBException {
        final byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        final ByteBuffer minOffsetKey = buildOffsetKeyByteBuffer(topicBytes, queueId, false);
        byte[] minOffsetBytes = this.rocksDBStorage.getOffset(minOffsetKey.array());
        Long startCQOffset = (minOffsetBytes != null) ? ByteBuffer.wrap(minOffsetBytes).getLong(OFFSET_CQ_OFFSET) : null;

        final ByteBuffer maxOffsetKey = buildOffsetKeyByteBuffer(topicBytes, queueId, true);
        byte[] maxOffsetBytes = this.rocksDBStorage.getOffset(maxOffsetKey.array());
        Long endCQOffset = (maxOffsetBytes != null) ? ByteBuffer.wrap(maxOffsetBytes).getLong(OFFSET_CQ_OFFSET) : null;

        writeBatch.delete(this.offsetCFH, minOffsetKey.array());
        writeBatch.delete(this.offsetCFH, maxOffsetKey.array());

        log.info("RocksDB offset table delete topic: {}, queueId: {}, minOffset: {}, maxOffset: {}", topic, queueId,
            startCQOffset, endCQOffset);
    }

    /** Drop the heap caches of a queue, after the offset column family deletion is committed. */
    void clearHeapOffset(String topic, int queueId) {
        String topicQueueId = buildTopicQueueId(topic, queueId);
        removeHeapMinCqOffset(topicQueueId);
        removeHeapMaxCqOffset(topicQueueId);
    }

    private void appendMaxPhyOffset(final WriteBatch writeBatch, final long maxPhyOffset) throws RocksDBException {
        final ByteBuffer maxPhyOffsetBB = this.maxPhyOffsetBB;
        maxPhyOffsetBB.position(0).limit(8);
        maxPhyOffsetBB.putLong(maxPhyOffset);
        maxPhyOffsetBB.flip();

        INNER_CHECKPOINT_TOPIC.position(0).limit(INNER_CHECKPOINT_TOPIC_LEN);
        writeBatch.put(this.offsetCFH, INNER_CHECKPOINT_TOPIC, maxPhyOffsetBB);
    }

    public long getMaxPhyOffset() throws RocksDBException {
        byte[] valueBytes = this.rocksDBStorage.getOffset(MAX_PHYSICAL_OFFSET_CHECKPOINT_KEY);
        if (valueBytes == null) {
            return 0;
        }
        ByteBuffer valueBB = ByteBuffer.wrap(valueBytes);
        return valueBB.getLong(0);
    }

    /**
     * Traverse the offset table to find dirty topic
     *
     * @param existTopicSet
     * @return
     */
    public Map<String, Set<Integer>> iterateOffsetTable2FindDirty(final Set<String> existTopicSet) {
        Map<String/* topic */, Set<Integer/* queueId */>> topicQueueIdToBeDeletedMap = new HashMap<>();

        try (RocksIterator iterator = rocksDBStorage.seekOffsetCF()) {
            if (iterator == null) {
                return topicQueueIdToBeDeletedMap;
            }
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                byte[] key = iterator.key();
                byte[] value = iterator.value();
                if (key == null || key.length <= OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES
                    || value == null || value.length != OFFSET_VALUE_LENGTH) {
                    continue;
                }
                ByteBuffer keyBB = ByteBuffer.wrap(key);
                int topicLen = keyBB.getInt(0);
                byte[] topicBytes = new byte[topicLen];
                /*
                 * "Topic Bytes Array Size" + "CTRL_1" = 4 + 1
                 */
                keyBB.position(4 + 1);
                keyBB.get(topicBytes);
                String topic = new String(topicBytes, StandardCharsets.UTF_8);
                if (TopicValidator.isSystemTopic(topic)) {
                    continue;
                }

                // LMQ topic offsets should NOT be removed
                if (MixAll.isLmq(topic)) {
                    continue;
                }

                /*
                 * "Topic Bytes Array Size" + "CTRL_1" + "Topic Bytes Array" + "CTRL_1"  + "Max(min)" + "CTRL_1"
                 *  = 4 + 1 + topicLen + 1 + 3 + 1
                 */
                int queueId = keyBB.getInt(4 + 1 + topicLen + 1 + 3 + 1);

                if (!existTopicSet.contains(topic)) {
                    ByteBuffer valueBB = ByteBuffer.wrap(value);
                    long cqOffset = valueBB.getLong(OFFSET_CQ_OFFSET);

                    Set<Integer> topicQueueIdSet = topicQueueIdToBeDeletedMap.get(topic);
                    if (topicQueueIdSet == null) {
                        Set<Integer> newSet = new HashSet<>();
                        newSet.add(queueId);
                        topicQueueIdToBeDeletedMap.put(topic, newSet);
                    } else {
                        topicQueueIdSet.add(queueId);
                    }
                    ERROR_LOG.info("RocksDBConsumeQueueOffsetTable has dirty cqOffset. topic: {}, queueId: {}, cqOffset: {}",
                        topic, queueId, cqOffset);
                }
            }
            try {
                // an invalid iterator is not a finished scan, log it so an incomplete result can be told apart
                iterator.status();
            } catch (RocksDBException e) {
                ERROR_LOG.error("iterateOffsetTable2FindDirty interrupted, the dirty queues are incomplete.", e);
            }
        } catch (Exception e) {
            ERROR_LOG.error("iterateOffsetTable2MarkDirtyCQ Failed.", e);
        }
        return topicQueueIdToBeDeletedMap;
    }

    public Long getMaxCqOffset(String topic, int queueId) throws RocksDBException {
        Long maxCqOffset = getHeapMaxCqOffset(topic, queueId);

        if (maxCqOffset == null) {
            final ByteBuffer byteBuffer = getMaxPhyAndCqOffsetInKV(topic, queueId);
            if (byteBuffer == null) {
                // a queue that was never dispatched is not cached, a cached miss would stay for good
                return null;
            }
            maxCqOffset = byteBuffer.getLong(OFFSET_CQ_OFFSET);
            if (maxCqOffset >= 0) {
                String topicQueueId = buildTopicQueueId(topic, queueId);
                Long prev = this.topicQueueMaxCqOffset.putIfAbsent(topicQueueId, maxCqOffset);
                if (null == prev) {
                    ROCKSDB_LOG.info("Max offset of {} is initialized to {} according to RocksDB", topicQueueId, maxCqOffset);
                }
                if (messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                    ROCKSDB_LOG.warn("updateMaxOffsetInQueue. {}, {}", topicQueueId, maxCqOffset);
                }
            }
        }

        return maxCqOffset;
    }

    /**
     * truncate dirty offset in rocksdb
     *
     * @param offsetToTruncate
     * @throws RocksDBException
     */
    public void truncateDirty(long offsetToTruncate) throws RocksDBException {
        correctMaxPyhOffset(offsetToTruncate);

        Function<OffsetEntry, Boolean> predicate = entry -> {
            if (entry.type == OffsetEntryType.MINIMUM) {
                return false;
            }
            // Normal entry offset MUST have the following inequality
            // entry commit-log offset + message-size-in-bytes <= offsetToTruncate;
            // otherwise, the consume queue contains dirty records to truncate;
            //
            // If the broker node is configured to use async-flush, it's possible consume queues contain
            //  pointers to message records that is not flushed and lost during restart.
            return entry.commitLogOffset >= offsetToTruncate;
        };

        Consumer<OffsetEntry> fn = entry -> {
            try {
                truncateDirtyOffset(entry.topic, entry.queueId);
            } catch (RocksDBException e) {
                log.error("Failed to truncate maximum offset of consume queue[topic={}, queue-id={}]",
                    entry.topic, entry.queueId, e);
            }
        };

        forEach(predicate, fn);
    }

    private Pair<Boolean, Long> isMinOffsetOk(final String topic, final int queueId,
        final long minPhyOffset) throws RocksDBException {
        PhyAndCQOffset phyAndCQOffset = getHeapMinOffset(topic, queueId);
        if (phyAndCQOffset != null) {
            final long phyOffset = phyAndCQOffset.getPhyOffset();
            final long cqOffset = phyAndCQOffset.getCqOffset();

            return (phyOffset >= minPhyOffset) ? new Pair<>(true, cqOffset) : new Pair<>(false, cqOffset);
        }
        ByteBuffer byteBuffer = getMinPhyAndCqOffsetInKV(topic, queueId);
        if (byteBuffer == null) {
            return new Pair<>(false, 0L);
        }
        final long phyOffset = byteBuffer.getLong(OFFSET_PHY_OFFSET);
        final long cqOffset = byteBuffer.getLong(OFFSET_CQ_OFFSET);
        if (phyOffset >= minPhyOffset) {
            String topicQueueId = buildTopicQueueId(topic, queueId);
            PhyAndCQOffset newPhyAndCQOffset = new PhyAndCQOffset(phyOffset, cqOffset);
            this.topicQueueMinOffset.putIfAbsent(topicQueueId, newPhyAndCQOffset);
            if (messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                ROCKSDB_LOG.warn("updateMinOffsetInQueue. {}, {}", topicQueueId, newPhyAndCQOffset);
            }
            return new Pair<>(true, cqOffset);
        }
        return new Pair<>(false, cqOffset);
    }

    private void truncateDirtyOffset(String topic, int queueId) throws RocksDBException {
        final ByteBuffer byteBuffer = getMaxPhyAndCqOffsetInKV(topic, queueId);
        if (byteBuffer == null) {
            return;
        }

        long maxPhyOffset = byteBuffer.getLong(OFFSET_PHY_OFFSET);
        long maxCqOffset = byteBuffer.getLong(OFFSET_CQ_OFFSET);
        long maxPhyOffsetInCQ = getMaxPhyOffset();

        if (maxPhyOffset >= maxPhyOffsetInCQ) {
            correctMaxCqOffset(topic, queueId, maxCqOffset, maxPhyOffsetInCQ);
            Long newMaxCqOffset = getHeapMaxCqOffset(topic, queueId);
            ROCKSDB_LOG.warn("truncateDirtyLogicFile topic: {}, queueId: {} from {} to {}", topic, queueId,
                maxPhyOffset, newMaxCqOffset);
        }
    }

    private void correctMaxPyhOffset(long maxPhyOffset) throws RocksDBException {
        if (!this.rocksDBStorage.hold()) {
            return;
        }
        try (WriteBatch writeBatch = new WriteBatch()) {
            long oldMaxPhyOffset = getMaxPhyOffset();
            if (oldMaxPhyOffset <= maxPhyOffset) {
                return;
            }
            log.info("correctMaxPyhOffset, oldMaxPhyOffset={}, newMaxPhyOffset={}", oldMaxPhyOffset, maxPhyOffset);
            appendMaxPhyOffset(writeBatch, maxPhyOffset);
            this.rocksDBStorage.batchPut(writeBatch);
        } catch (RocksDBException e) {
            ERROR_LOG.error("correctMaxPyhOffset Failed.", e);
            throw e;
        } finally {
            this.rocksDBStorage.release();
        }
    }

    public long getMinCqOffset(String topic, int queueId) throws RocksDBException {
        final long minPhyOffset = this.messageStore.getMinPhyOffset();
        Pair<Boolean, Long> pair = isMinOffsetOk(topic, queueId, minPhyOffset);
        final long cqOffset = pair.getObject2();
        if (!pair.getObject1() && correctMinCqOffset(topic, queueId, cqOffset, minPhyOffset)) {
            PhyAndCQOffset phyAndCQOffset = getHeapMinOffset(topic, queueId);
            if (phyAndCQOffset != null) {
                if (this.messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                    ROCKSDB_LOG.warn("getMinOffsetInQueue miss heap. topic: {}, queueId: {}, old: {}, new: {}",
                        topic, queueId, cqOffset, phyAndCQOffset);
                }
                return phyAndCQOffset.getCqOffset();
            }
        }
        return cqOffset;
    }

    public Long getMaxPhyOffset(String topic, int queueId) {
        try {
            ByteBuffer byteBuffer = getMaxPhyAndCqOffsetInKV(topic, queueId);
            if (byteBuffer != null) {
                return byteBuffer.getLong(OFFSET_PHY_OFFSET);
            }
        } catch (Exception e) {
            ERROR_LOG.info("getMaxPhyOffset error. topic: {}, queueId: {}", topic, queueId);
        }
        return null;
    }

    private ByteBuffer getMinPhyAndCqOffsetInKV(String topic, int queueId) throws RocksDBException {
        return getPhyAndCqOffsetInKV(topic, queueId, false);
    }

    private ByteBuffer getMaxPhyAndCqOffsetInKV(String topic, int queueId) throws RocksDBException {
        return getPhyAndCqOffsetInKV(topic, queueId, true);
    }

    private ByteBuffer getPhyAndCqOffsetInKV(String topic, int queueId, boolean max) throws RocksDBException {
        final byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        final ByteBuffer keyBB = buildOffsetKeyByteBuffer(topicBytes, queueId, max);

        byte[] value = this.rocksDBStorage.getOffset(keyBB.array());
        return (value != null) ? ByteBuffer.wrap(value) : null;
    }

    private String buildTopicQueueId(final String topic, final int queueId) {
        return topic + "-" + queueId;
    }

    private void putHeapMinCqOffset(final String topic, final int queueId, final long minPhyOffset,
        final long minCQOffset) {
        String topicQueueId = buildTopicQueueId(topic, queueId);
        PhyAndCQOffset phyAndCQOffset = new PhyAndCQOffset(minPhyOffset, minCQOffset);
        this.topicQueueMinOffset.put(topicQueueId, phyAndCQOffset);
    }

    private void putHeapMaxCqOffset(final String topic, final int queueId, final long maxOffset) {
        String topicQueueId = buildTopicQueueId(topic, queueId);
        if (maxOffset < 0) {
            // an empty queue has nothing to cache, the next read falls back to the kv
            removeHeapMaxCqOffset(topicQueueId);
            return;
        }
        Long prev = this.topicQueueMaxCqOffset.put(topicQueueId, maxOffset);
        if (prev != null && prev > maxOffset) {
            ERROR_LOG.error("Max offset of consume-queue[topic={}, queue-id={}] regressed. prev-max={}, current-max={}",
                topic, queueId, prev, maxOffset);
        }
        if (null == prev && MixAll.isLmq(topic)) {
            lmqCounter.incrementAndGet();
        }
    }

    private PhyAndCQOffset getHeapMinOffset(final String topic, final int queueId) {
        return this.topicQueueMinOffset.get(buildTopicQueueId(topic, queueId));
    }

    private Long getHeapMaxCqOffset(final String topic, final int queueId) {
        String topicQueueId = buildTopicQueueId(topic, queueId);
        return this.topicQueueMaxCqOffset.get(topicQueueId);
    }

    private PhyAndCQOffset removeHeapMinCqOffset(String topicQueueId) {
        return this.topicQueueMinOffset.remove(topicQueueId);
    }

    private Long removeHeapMaxCqOffset(String topicQueueId) {
        Long prev = this.topicQueueMaxCqOffset.remove(topicQueueId);
        if (prev != null && topicQueueId.startsWith(MixAll.LMQ_PREFIX)) {
            lmqCounter.decrementAndGet();
        }
        return prev;
    }

    public void updateCqOffset(final String topic, final int queueId, final long phyOffset,
        final long cqOffset, boolean max) throws RocksDBException {
        if (!this.rocksDBStorage.hold()) {
            return;
        }
        try (WriteBatch writeBatch = new WriteBatch()) {
            final byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
            final ByteBuffer offsetKey = buildOffsetKeyByteBuffer(topicBytes, queueId, max);

            final ByteBuffer offsetValue = buildOffsetValueByteBuffer(phyOffset, cqOffset);
            writeBatch.put(this.offsetCFH, offsetKey.array(), offsetValue.array());
            this.rocksDBStorage.batchPut(writeBatch);

            if (max) {
                putHeapMaxCqOffset(topic, queueId, cqOffset);
            } else {
                putHeapMinCqOffset(topic, queueId, phyOffset, cqOffset);
            }
        } catch (RocksDBException e) {
            ERROR_LOG.error("updateCqOffset({}) failed.", max ? "max" : "min", e);
            throw e;
        } finally {
            this.rocksDBStorage.release();
            if (messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                ROCKSDB_LOG.warn("updateCqOffset({}). topic: {}, queueId: {}, phyOffset: {}, cqOffset: {}",
                    max ? "max" : "min", topic, queueId, phyOffset, cqOffset);
            }
        }
    }

    public int getLmqNum() {
        return lmqCounter.get();
    }

    public boolean isLmqExist(String lmqTopic) {
        return this.topicQueueMaxCqOffset.containsKey(buildTopicQueueId(lmqTopic, 0));
    }

    private boolean correctMaxCqOffset(final String topic, final int queueId, final long maxCQOffset,
        final long maxPhyOffsetInCQ) throws RocksDBException {
        // 'getMinOffsetInQueue' may correct minCqOffset and put it into heap
        long minCQOffset = getMinCqOffset(topic, queueId);
        PhyAndCQOffset minPhyAndCQOffset = getHeapMinOffset(topic, queueId);
        if (minPhyAndCQOffset == null
            || minPhyAndCQOffset.getCqOffset() != minCQOffset
            || minPhyAndCQOffset.getPhyOffset() > maxPhyOffsetInCQ) {
            ROCKSDB_LOG.info("[BUG] correctMaxCqOffset error! topic: {}, queueId: {}, maxPhyOffsetInCQ: {}, "
                    + "minCqOffset: {}, phyAndCQOffset: {}",
                topic, queueId, maxPhyOffsetInCQ, minCQOffset, minPhyAndCQOffset);
            throw new RocksDBException("correctMaxCqOffset error");
        }

        PhyAndCQOffset targetPhyAndCQOffset = this.rocksDBConsumeQueueTable.binarySearchInCQ(topic, queueId, maxCQOffset,
            minCQOffset, maxPhyOffsetInCQ, false);

        long targetCQOffset = targetPhyAndCQOffset.getCqOffset();
        long targetPhyOffset = targetPhyAndCQOffset.getPhyOffset();

        if (targetCQOffset == -1) {
            if (maxCQOffset != minCQOffset) {
                updateCqOffset(topic, queueId, minPhyAndCQOffset.getPhyOffset(), minCQOffset, true);
            }
            if (messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                ROCKSDB_LOG.warn("correct error. {}, {}, {}, {}, {}", topic, queueId, minCQOffset, maxCQOffset, minPhyAndCQOffset.getPhyOffset());
            }
            return false;
        } else {
            updateCqOffset(topic, queueId, targetPhyOffset, targetCQOffset, true);
            return true;
        }
    }

    private boolean correctMinCqOffset(final String topic, final int queueId,
        final long minCQOffset, final long minPhyOffset) throws RocksDBException {
        final ByteBuffer maxBB = getMaxPhyAndCqOffsetInKV(topic, queueId);
        if (maxBB == null) {
            updateCqOffset(topic, queueId, minPhyOffset, 0L, false);
            return true;
        }
        final long maxPhyOffset = maxBB.getLong(OFFSET_PHY_OFFSET);
        final long maxCQOffset = maxBB.getLong(OFFSET_CQ_OFFSET);

        if (maxPhyOffset < minPhyOffset) {
            updateCqOffset(topic, queueId, minPhyOffset, maxCQOffset + 1, false);
            return true;
        }

        PhyAndCQOffset phyAndCQOffset = this.rocksDBConsumeQueueTable.binarySearchInCQ(topic, queueId, maxCQOffset,
            minCQOffset, minPhyOffset, true);
        long targetCQOffset = phyAndCQOffset.getCqOffset();
        long targetPhyOffset = phyAndCQOffset.getPhyOffset();

        if (targetCQOffset == -1) {
            if (maxCQOffset != minCQOffset) {
                updateCqOffset(topic, queueId, maxPhyOffset, maxCQOffset, false);
            }
            if (messageStore.getMessageStoreConfig().isEnableRocksDBLog()) {
                ROCKSDB_LOG.warn("correct error. {}, {}, {}, {}, {}", topic, queueId, minCQOffset, maxCQOffset, minPhyOffset);
            }
            return false;
        } else {
            updateCqOffset(topic, queueId, targetPhyOffset, targetCQOffset, false);
            return true;
        }
    }

    public static Pair<ByteBuffer, ByteBuffer> getOffsetByteBufferPair() {
        ByteBuffer offsetKey = ByteBuffer.allocateDirect(RocksDBConsumeQueueStore.MAX_KEY_LEN);
        ByteBuffer offsetValue = ByteBuffer.allocateDirect(OFFSET_VALUE_LENGTH);
        return new Pair<>(offsetKey, offsetValue);
    }

    static void buildOffsetKeyAndValueByteBuffer(final Pair<ByteBuffer, ByteBuffer> offsetBBPair,
        final DispatchEntry entry) {
        final ByteBuffer offsetKey = offsetBBPair.getObject1();
        buildOffsetKeyByteBuffer(offsetKey, entry.topic, entry.queueId, true);

        final ByteBuffer offsetValue = offsetBBPair.getObject2();
        buildOffsetValueByteBuffer(offsetValue, entry.commitLogOffset, entry.queueOffset);
    }

    private static ByteBuffer buildOffsetKeyByteBuffer(final byte[] topicBytes, final int queueId, final boolean max) {
        ByteBuffer byteBuffer = ByteBuffer.allocate(OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES + topicBytes.length);
        buildOffsetKeyByteBuffer0(byteBuffer, topicBytes, queueId, max);
        return byteBuffer;
    }

    public static void buildOffsetKeyByteBuffer(final ByteBuffer byteBuffer, final byte[] topicBytes,
        final int queueId, final boolean max) {
        byteBuffer.position(0).limit(OFFSET_KEY_LENGTH_WITHOUT_TOPIC_BYTES + topicBytes.length);
        buildOffsetKeyByteBuffer0(byteBuffer, topicBytes, queueId, max);
    }

    private static void buildOffsetKeyByteBuffer0(final ByteBuffer byteBuffer, final byte[] topicBytes,
        final int queueId, final boolean max) {
        byteBuffer.putInt(topicBytes.length).put(CTRL_1).put(topicBytes).put(CTRL_1);
        if (max) {
            byteBuffer.put(MAX_BYTES);
        } else {
            byteBuffer.put(MIN_BYTES);
        }
        byteBuffer.put(CTRL_1).putInt(queueId);
        byteBuffer.flip();
    }

    private static void buildOffsetValueByteBuffer(final ByteBuffer byteBuffer, final long phyOffset,
        final long cqOffset) {
        byteBuffer.position(0).limit(OFFSET_VALUE_LENGTH);
        buildOffsetValueByteBuffer0(byteBuffer, phyOffset, cqOffset);
    }

    private static ByteBuffer buildOffsetValueByteBuffer(final long phyOffset, final long cqOffset) {
        final ByteBuffer byteBuffer = ByteBuffer.allocate(OFFSET_VALUE_LENGTH);
        buildOffsetValueByteBuffer0(byteBuffer, phyOffset, cqOffset);
        return byteBuffer;
    }

    private static void buildOffsetValueByteBuffer0(final ByteBuffer byteBuffer, final long phyOffset,
        final long cqOffset) {
        byteBuffer.putLong(phyOffset).putLong(cqOffset);
        byteBuffer.flip();
    }

    static class PhyAndCQOffset {
        private final long phyOffset;
        private final long cqOffset;

        public PhyAndCQOffset(final long phyOffset, final long cqOffset) {
            this.phyOffset = phyOffset;
            this.cqOffset = cqOffset;
        }

        public long getPhyOffset() {
            return this.phyOffset;
        }

        public long getCqOffset() {
            return this.cqOffset;
        }

        @Override
        public String toString() {
            return "[cqOffset=" + cqOffset + ", phyOffset=" + phyOffset + "]";
        }
    }
}
