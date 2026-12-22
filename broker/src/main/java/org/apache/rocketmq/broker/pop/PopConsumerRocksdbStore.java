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
package org.apache.rocketmq.broker.pop;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.apache.rocketmq.broker.util.GroupCommitService;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.config.AbstractRocksDBStorage;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.store.rocksdb.RocksDBOptionsFactory;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PopConsumerRocksdbStore extends AbstractRocksDBStorage implements PopConsumerKVStore {

    private static final Logger log = LoggerFactory.getLogger(LoggerName.ROCKETMQ_POP_LOGGER_NAME);
    private static final byte[] COLUMN_FAMILY_NAME = "popState".getBytes(StandardCharsets.UTF_8);

    private final GroupCommitService<Mutation> writer;
    private WriteOptions writeOptions;
    protected ColumnFamilyHandle columnFamilyHandle;
    private final long blockCacheSize;
    private final long writeBufferSize;

    public PopConsumerRocksdbStore(String filePath, long blockCacheSize, long writeBufferSize) {
        this(filePath, blockCacheSize, writeBufferSize, BrokerConfig.DEFAULT_POP_KV_COMMIT_QUEUE_CAPACITY,
            BrokerConfig.DEFAULT_POP_KV_COMMIT_CALLBACK_THREADS);
    }

    public PopConsumerRocksdbStore(String filePath, long blockCacheSize, long writeBufferSize,
        int queueCapacity, int callbackThreads) {
        super(filePath);
        this.writer = new GroupCommitService<>("PopConsumerGroupCommit", queueCapacity, 128, callbackThreads, this::commit);
        this.blockCacheSize = blockCacheSize;
        this.writeBufferSize = writeBufferSize;
    }

    // https://www.cnblogs.com/renjc/p/rocksdb-class-db.html
    // https://github.com/johnzeng/rocksdb-doc-cn/blob/master/doc/RocksDB-Tuning-Guide.md
    protected void initOptions() {
        this.options = RocksDBOptionsFactory.createDBOptions();

        this.writeOptions = new WriteOptions();
        this.writeOptions.setSync(true);
        this.writeOptions.setDisableWAL(false);
        this.writeOptions.setNoSlowdown(false);

        this.compactRangeOptions = new CompactRangeOptions();
        this.compactRangeOptions.setBottommostLevelCompaction(
            CompactRangeOptions.BottommostLevelCompaction.kForce);
        this.compactRangeOptions.setAllowWriteStall(true);
        this.compactRangeOptions.setExclusiveManualCompaction(false);
        this.compactRangeOptions.setChangeLevel(true);
        this.compactRangeOptions.setTargetLevel(-1);
        this.compactRangeOptions.setMaxSubcompactions(4);
    }

    @Override
    protected boolean postLoad() {
        try {
            UtilAll.ensureDirOK(this.dbPath);
            initOptions();

            // init column family here
            ColumnFamilyOptions defaultOptions = RocksDBOptionsFactory.createPopCFOptions(blockCacheSize, writeBufferSize);
            ColumnFamilyOptions popStateOptions = RocksDBOptionsFactory.createPopCFOptions(blockCacheSize, writeBufferSize);
            this.cfOptions.add(defaultOptions);
            this.cfOptions.add(popStateOptions);

            List<ColumnFamilyDescriptor> cfDescriptors = new ArrayList<>();
            cfDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, defaultOptions));
            cfDescriptors.add(new ColumnFamilyDescriptor(COLUMN_FAMILY_NAME, popStateOptions));
            this.open(cfDescriptors);
            this.defaultCFHandle = cfHandles.get(0);
            this.columnFamilyHandle = cfHandles.get(1);
            this.writer.start();

            log.debug("PopConsumerRocksdbStore init, filePath={}", this.dbPath);
        } catch (final Exception e) {
            log.error("PopConsumerRocksdbStore init error, filePath={}", this.dbPath, e);
            return false;
        }
        return true;
    }

    public String getFilePath() {
        return this.dbPath;
    }

    @Override
    public synchronized boolean shutdown() {
        writer.shutdown();
        return super.shutdown();
    }

    @Override
    public void writeRecords(List<PopConsumerRecord> records) {
        if (!records.isEmpty()) {
            writer.submitAndWait(mutation(Collections.emptyList(), records));
        }
    }

    @Override
    public void deleteRecords(List<PopConsumerRecord> records) {
        if (!records.isEmpty()) {
            writer.submitAndWait(mutation(records, Collections.emptyList()));
        }
    }

    @Override
    public CompletableFuture<Void> updateRecordsAsync(List<PopConsumerRecord> deletes, List<PopConsumerRecord> puts) {
        if (deletes.isEmpty() && puts.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return writer.submit(mutation(deletes, puts));
    }

    @Override
    public CompletableFuture<Void> deleteRecordsAsync(Supplier<List<PopConsumerRecord>> prepareDeletes) {
        return writer.submitPrepared(() -> {
            List<PopConsumerRecord> deletes = prepareDeletes.get();
            return deletes.isEmpty() ? null : mutation(deletes, Collections.emptyList());
        });
    }

    private Mutation mutation(List<PopConsumerRecord> deletes, List<PopConsumerRecord> puts) {
        return batch -> {
            for (PopConsumerRecord record : deletes) {
                batch.delete(columnFamilyHandle, record.getKeyBytes());
            }
            for (PopConsumerRecord record : puts) {
                batch.put(columnFamilyHandle, record.getKeyBytes(), record.getValueBytes());
            }
        };
    }

    void commit(List<Mutation> requests) {
        try (WriteBatch batch = new WriteBatch()) {
            // Preserve request order even when consecutive changes touch the same key.
            for (Mutation request : requests) {
                request.appendTo(batch);
            }
            db.write(writeOptions, batch);
        } catch (RocksDBException e) {
            throw new RuntimeException("Failed to commit POP checkpoints", e);
        }
    }

    interface Mutation {
        void appendTo(WriteBatch batch) throws RocksDBException;
    }

    @Override
    // https://github.com/facebook/rocksdb/issues/10300
    public List<PopConsumerRecord> scanExpiredRecords(long lower, long upper, int maxCount) {
        // In RocksDB, we can use SstPartitionerFixedPrefixFactory in cfOptions
        // and new ColumnFamilyOptions().useFixedLengthPrefixExtractor() to
        // configure prefix indexing to improve the performance of scans.
        // However, in the current implementation, this is not the bottleneck.
        List<PopConsumerRecord> consumerRecordList = new ArrayList<>();
        try (ReadOptions scanOptions = new ReadOptions()
            .setIterateLowerBound(new Slice(ByteBuffer.allocate(Long.BYTES).putLong(lower).array()))
            .setIterateUpperBound(new Slice(ByteBuffer.allocate(Long.BYTES).putLong(upper).array()));
             RocksIterator iterator = db.newIterator(this.columnFamilyHandle, scanOptions)) {
            iterator.seek(ByteBuffer.allocate(Long.BYTES).putLong(lower).array());
            while (iterator.isValid() && consumerRecordList.size() < maxCount) {
                consumerRecordList.add(PopConsumerRecord.decode(iterator.value()));
                iterator.next();
            }
        }
        return consumerRecordList;
    }

    @Override
    protected void preShutdown() {
        if (this.writeOptions != null) {
            this.writeOptions.close();
        }
        if (this.columnFamilyHandle != null) {
            this.columnFamilyHandle.close();
        }
    }
}
