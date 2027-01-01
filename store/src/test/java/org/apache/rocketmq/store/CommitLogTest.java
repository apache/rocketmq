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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.config.FlushDiskType;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.config.StorePathConfigHelper;
import org.apache.rocketmq.store.logfile.MappedFile;
import org.apache.rocketmq.store.stats.BrokerStatsManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests CommitLog recovery on an intact, corrupted, and multi-file commit log.
 */
public class CommitLogTest {

    private static final String TOPIC = "CommitLogRecoveryTestTopic";
    private static final int QUEUE_ID = 0;
    private static final int DEFAULT_MAPPED_FILE_SIZE = 8 * 1024;
    private static final int MULTI_FILE_SIZE = 1024;
    private static final int BODY_LENGTH = 128;
    // For a V1 message with IPv4 born/store hosts, body starts 88 bytes after the message offset.
    private static final int BODY_OFFSET = 88;

    private String rootDir;

    @Before
    public void init() {
        rootDir = System.getProperty("java.io.tmpdir") + File.separator + "commitlog-recovery-" + UUID.randomUUID();
    }

    @After
    public void destroy() {
        UtilAll.deleteFile(new File(rootDir));
    }

    @Test
    public void testRecoverNormallyOnIntactCommitLog() throws Exception {
        DefaultMessageStore store = startNewStore(DEFAULT_MAPPED_FILE_SIZE);
        long lastEnd;
        try {
            lastEnd = 0;
            for (int i = 0; i < 3; i++) {
                long[] range = putMessage(store);
                lastEnd = range[0] + range[1];
            }
            StoreTestUtil.waitCommitLogReput(store);
            assertEquals(lastEnd, store.getMaxPhyOffset());
            assertEquals(3L, store.getMaxOffsetInQueue(TOPIC, QUEUE_ID));
        } finally {
            store.shutdown();
        }
        assertFalse(abortFileExists());

        DefaultMessageStore recovered = buildStore(DEFAULT_MAPPED_FILE_SIZE);
        try {
            assertTrue(recovered.load());
            assertRecoveredState(recovered, lastEnd, 3L);
        } finally {
            shutdownAndDestroy(recovered);
        }
    }

    @Test
    public void testRecoverNormallyTruncatesCorruptedLastMessage() throws Exception {
        DefaultMessageStore store = startNewStore(DEFAULT_MAPPED_FILE_SIZE);
        long corruptedStart;
        long writtenEnd;
        try {
            long[] last = null;
            for (int i = 0; i < 3; i++) {
                last = putMessage(store);
            }
            corruptedStart = last[0];
            writtenEnd = last[0] + last[1];
            StoreTestUtil.waitCommitLogReput(store);
            assertEquals(writtenEnd, store.getMaxPhyOffset());
            assertEquals(3L, store.getMaxOffsetInQueue(TOPIC, QUEUE_ID));
        } finally {
            store.shutdown();
        }
        assertFalse(abortFileExists());
        corruptBodyInCommitLog(DEFAULT_MAPPED_FILE_SIZE, corruptedStart);

        DefaultMessageStore recovered = buildStore(DEFAULT_MAPPED_FILE_SIZE);
        try {
            assertTrue(recovered.load());
            assertRecoveredState(recovered, corruptedStart, 2L);

            recovered.start();
            long[] appended = putMessage(recovered);
            assertEquals(corruptedStart, appended[0]);
        } finally {
            shutdownAndDestroy(recovered);
        }
    }

    @Test
    public void testRecoverNormallyTruncatesAcrossMultipleFiles() throws Exception {
        DefaultMessageStore store = startNewStore(MULTI_FILE_SIZE);
        long corruptedStart = -1;
        long corruptedIndex = -1;
        try {
            int writtenCount = 0;
            while (store.getCommitLog().getMappedFileQueue().getMappedFiles().size() < 3) {
                long[] range = putMessage(store);
                if (corruptedStart < 0 && range[0] >= 2L * MULTI_FILE_SIZE) {
                    corruptedStart = range[0];
                    corruptedIndex = writtenCount;
                }
                writtenCount++;
                if (writtenCount > 50) {
                    break;
                }
            }
            assertTrue("expected at least 3 commit log files",
                store.getCommitLog().getMappedFileQueue().getMappedFiles().size() >= 3);
            assertTrue("expected a message in the third commit log file", corruptedStart >= 0);
            assertTrue(thirdCommitLogFile().exists());
            StoreTestUtil.waitCommitLogReput(store);
            assertEquals(2L * MULTI_FILE_SIZE, corruptedStart);
        } finally {
            store.shutdown();
        }
        assertFalse(abortFileExists());
        corruptBodyInCommitLog(MULTI_FILE_SIZE, corruptedStart);

        DefaultMessageStore recovered = buildStore(MULTI_FILE_SIZE);
        try {
            assertTrue(recovered.load());
            assertRecoveredState(recovered, corruptedStart, corruptedIndex);
            assertEquals(3, recovered.getCommitLog().getMappedFileQueue().getMappedFiles().size());
            assertTrue(thirdCommitLogFile().exists());
        } finally {
            shutdownAndDestroy(recovered);
        }
    }

    @Test
    public void testRecoverAbnormallyTruncatesCorruptedLastMessage() throws Exception {
        DefaultMessageStore store = startNewStore(DEFAULT_MAPPED_FILE_SIZE);
        long corruptedStart;
        try {
            long[] last = null;
            for (int i = 0; i < 3; i++) {
                last = putMessage(store);
            }
            corruptedStart = last[0];
            StoreTestUtil.waitCommitLogReput(store);
        } finally {
            store.shutdown();
        }
        assertFalse(abortFileExists());
        corruptBodyInCommitLog(DEFAULT_MAPPED_FILE_SIZE, corruptedStart);
        assertTrue(new File(StorePathConfigHelper.getAbortFile(rootDir)).createNewFile());

        DefaultMessageStore recovered = buildStore(DEFAULT_MAPPED_FILE_SIZE);
        try {
            assertTrue(recovered.load());
            assertRecoveredState(recovered, corruptedStart, 2L);
        } finally {
            shutdownAndDestroy(recovered);
        }
    }

    private DefaultMessageStore startNewStore(int mappedFileSize) throws Exception {
        DefaultMessageStore store = buildStore(mappedFileSize);
        assertTrue(store.load());
        store.start();
        return store;
    }

    private DefaultMessageStore buildStore(int mappedFileSize) throws Exception {
        MessageStoreConfig config = new MessageStoreConfig();
        config.setStorePathRootDir(rootDir);
        config.setStorePathCommitLog(rootDir + File.separator + "commitlog");
        config.setMappedFileSizeCommitLog(mappedFileSize);
        config.setMappedFileSizeConsumeQueue(4 * 1024);
        config.setMaxHashSlotNum(100);
        config.setMaxIndexNum(100 * 10);
        config.setFlushDiskType(FlushDiskType.SYNC_FLUSH);
        config.setHaListenPort(0);
        config.setFlushIntervalConsumeQueue(1);
        return new DefaultMessageStore(config, new BrokerStatsManager("CommitLogTest", true),
            (topic, queueId, logicOffset, tagsCode, msgStoreTime, filterBitMap, properties) -> {
            }, new BrokerConfig(), new ConcurrentHashMap<>());
    }

    private long[] putMessage(DefaultMessageStore store) {
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(TOPIC);
        msg.setTags("TAG1");
        msg.setKeys("KEY1");
        msg.setBody(new byte[BODY_LENGTH]);
        msg.setQueueId(QUEUE_ID);
        msg.setSysFlag(0);
        msg.setBornTimestamp(System.currentTimeMillis());
        msg.setBornHost(new InetSocketAddress("127.0.0.1", 0));
        msg.setStoreHost(new InetSocketAddress("127.0.0.1", 8123));

        PutMessageResult result = store.putMessage(msg);
        assertEquals(PutMessageStatus.PUT_OK, result.getPutMessageStatus());
        AppendMessageResult appendResult = result.getAppendMessageResult();
        assertNotNull(appendResult);
        return new long[] {appendResult.getWroteOffset(), appendResult.getWroteBytes()};
    }

    private void assertRecoveredState(DefaultMessageStore store, long expectedMaxOffset,
        long expectedQueueOffset) throws Exception {
        assertEquals(expectedMaxOffset, store.getMaxPhyOffset());
        MappedFileQueue mappedFileQueue = store.getCommitLog().getMappedFileQueue();
        assertEquals(expectedMaxOffset, mappedFileQueue.getFlushedWhere());
        assertEquals(expectedMaxOffset, mappedFileQueue.getCommittedWhere());
        MappedFile lastMappedFile = mappedFileQueue.getLastMappedFile();
        assertNotNull(lastMappedFile);
        assertEquals((int) (expectedMaxOffset - lastMappedFile.getFileFromOffset()),
            lastMappedFile.getWrotePosition());
        assertEquals(expectedQueueOffset, store.getMaxOffsetInQueue(TOPIC, QUEUE_ID));
    }

    private void corruptBodyInCommitLog(int mappedFileSize, long messageStart) throws Exception {
        long fileFromOffset = messageStart / mappedFileSize * mappedFileSize;
        File commitLogFile = new File(rootDir + File.separator + "commitlog" + File.separator
            + UtilAll.offset2FileName(fileFromOffset));
        long position = messageStart - fileFromOffset + BODY_OFFSET;
        try (RandomAccessFile raf = new RandomAccessFile(commitLogFile, "rw")) {
            raf.seek(position);
            int original = raf.read();
            raf.seek(position);
            raf.write(original ^ 0xFF);
        }
    }

    private File thirdCommitLogFile() {
        return new File(rootDir + File.separator + "commitlog" + File.separator
            + UtilAll.offset2FileName(2L * MULTI_FILE_SIZE));
    }

    private boolean abortFileExists() {
        return new File(StorePathConfigHelper.getAbortFile(rootDir)).exists();
    }

    private void shutdownAndDestroy(DefaultMessageStore store) {
        if (store == null) {
            return;
        }
        store.shutdown();
        store.destroy();
    }
}
