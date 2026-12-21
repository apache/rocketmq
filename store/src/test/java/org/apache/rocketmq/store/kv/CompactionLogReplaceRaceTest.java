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
package org.apache.rocketmq.store.kv;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.rocketmq.common.SystemClock;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.CommitLog;
import org.apache.rocketmq.store.GetMessageResult;
import org.apache.rocketmq.store.GetMessageStatus;
import org.apache.rocketmq.store.MappedFileQueue;
import org.apache.rocketmq.store.MessageExtEncoder;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.PutMessageLock;
import org.apache.rocketmq.store.PutMessageResult;
import org.apache.rocketmq.store.PutMessageSpinLock;
import org.apache.rocketmq.store.PutMessageStatus;
import org.apache.rocketmq.store.SelectMappedBufferResult;
import org.apache.rocketmq.store.StoreStatsService;
import org.apache.rocketmq.store.config.BrokerRole;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.logfile.MappedFile;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Deterministic regression tests for the compaction file replacement race reported in issue #11675.
 */
public class CompactionLogReplaceRaceTest {

    private static final String TOPIC = "compactionRaceTopic";
    private static final int QUEUE_ID = 0;
    private static final int CQ_FILE_SIZE = 46 * 10;
    private static final int COMPACTION_MAPPED_FILE_SIZE = CQ_FILE_SIZE * 5;

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    private CompactionLog clog;
    private MessageStoreConfig storeConfig;
    private MessageExtEncoder encoder;
    private Path compactionRoot;
    private SocketAddress storeHost;
    private SocketAddress bornHost;

    @Before
    public void setUp() throws Exception {
        File root = tmpFolder.newFolder("compaction");
        compactionRoot = root.toPath();
        String logPath = compactionRoot.resolve("compactionLog").toString();
        String cqPath = compactionRoot.resolve("compactionCq").toString();

        storeHost = new InetSocketAddress(InetAddress.getLoopbackAddress(), 8123);
        bornHost = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

        storeConfig = new MessageStoreConfig();
        storeConfig.setCompactionCqMappedFileSize(CQ_FILE_SIZE);
        storeConfig.setCompactionMappedFileSize(COMPACTION_MAPPED_FILE_SIZE);
        storeConfig.setSearchBcqByCacheEnable(false);
        storeConfig.setBrokerRole(BrokerRole.ASYNC_MASTER);
        // Use the same non-reentrant PutMessageSpinLock implementation as production with
        // useReentrantLockWhenPutMessage=false to catch any accidental recursive lock acquisition.
        storeConfig.setUseReentrantLockWhenPutMessage(false);

        MessageStore messageStore = mock(MessageStore.class);
        when(messageStore.getMessageStoreConfig()).thenReturn(storeConfig);
        CommitLog commitLog = mock(CommitLog.class);
        when(commitLog.getCommitLogSize()).thenReturn(1024 * 1024);
        when(messageStore.getCommitLog()).thenReturn(commitLog);
        when(messageStore.getStoreStatsService()).thenReturn(new StoreStatsService());
        when(messageStore.getSystemClock()).thenReturn(new SystemClock());

        CompactionStore compactionStore = mock(CompactionStore.class);
        when(compactionStore.getOffsetMapSize()).thenReturn(1024);
        when(compactionStore.getCompactionLogPath()).thenReturn(logPath);
        when(compactionStore.getCompactionCqPath()).thenReturn(cqPath);
        when(compactionStore.getPositionMgr()).thenReturn(new CompactionPositionMgr(compactionRoot.toString()));

        clog = new CompactionLog(messageStore, compactionStore, TOPIC, QUEUE_ID);
        clog.load(true);
        encoder = new MessageExtEncoder(storeConfig);
    }

    @After
    public void tearDown() {
        if (clog != null) {
            try {
                clog.getCQ().getMappedFileQueue().destroy();
            } catch (Throwable ignore) {
                // best effort cleanup for a failed test
            }
            try {
                clog.getLog().destroy();
            } catch (Throwable ignore) {
                // best effort cleanup for a failed test
            }
            try {
                CompactionLog.TopicPartitionLog current = currentLog();
                current.clean(true, true);
            } catch (Throwable ignore) {
                // best effort cleanup for a failed test
            }
        }
    }

    @Test
    public void testConcurrentAppendDoesNotObserveClearedLiveListDuringSwap() throws Exception {
        CompactionLog.TopicPartitionLog current = currentLog();
        GateableMappedFileQueue gatedLogQueue = new GateableMappedFileQueue(
            clog.getLog().getStorePath(), clog.getLog().getMappedFileSize());
        current.mappedFileQueue = gatedLogQueue;

        Map<String, String> expectedLatest = new HashMap<>();
        for (int i = 0; i < 12; i++) {
            String key = "key-" + (i % 3);
            String value = "initial-" + i;
            assertEquals(PutMessageStatus.PUT_OK, append(current, i, key, value));
            expectedLatest.put(key, value);
        }

        CompactionLog.ProcessFileList compactFiles = clog.getCompactionFile();
        assertNotNull(compactFiles);

        CountDownLatch writerSettled = new CountDownLatch(1);
        ObservablePutMessageLock observablePutLock = new ObservablePutMessageLock(writerSettled);
        FieldUtils.writeField(clog, "putMessageLock", observablePutLock, true);

        gatedLogQueue.armClearGate();
        AtomicReference<Throwable> replaceError = new AtomicReference<>();
        Thread replacer = new Thread(() -> {
            try {
                clog.compactAndReplace(compactFiles);
            } catch (Throwable t) {
                replaceError.set(t);
            }
        }, "compaction-replacer");
        Thread writer = new Thread(() -> {
            try {
                for (int j = 0; j < 2; j++) {
                    assertEquals(PutMessageStatus.PUT_OK, append(current, 12 + j, "key-" + j, "race-" + j));
                }
            } catch (Throwable t) {
                replaceError.compareAndSet(null, t);
            } finally {
                writerSettled.countDown();
            }
        }, "compaction-writer");

        try {
            replacer.start();
            assertTrue("replaceFiles did not reach dest.clear()",
                gatedLogQueue.awaitClearEntered(10, TimeUnit.SECONDS));
            writer.start();
            // Old code lets the writer finish while the live list is empty. Fixed code holds the
            // put lock during the swap, so the writer signals contention and waits for the swap.
            assertTrue("writer neither completed nor contended on put lock",
                writerSettled.await(10, TimeUnit.SECONDS));
            gatedLogQueue.releaseClearGate();
        } finally {
            gatedLogQueue.releaseClearGate();
            replacer.join(15000);
            writer.join(15000);
        }

        assertFalse("replacer thread did not finish", replacer.isAlive());
        assertFalse("writer thread did not finish", writer.isAlive());
        assertNull("replacement failed: " + replaceError.get(), replaceError.get());

        expectedLatest.put("key-0", "race-0");
        expectedLatest.put("key-1", "race-1");

        assertLiveListsHealthy();
        assertEquals(expectedLatest, latestValues(readAllMessages()));
    }

    @Test
    public void testConcurrentRollDuringCompactionPreparationIsPreserved() throws Exception {
        CompactionLog.TopicPartitionLog current = currentLog();
        Map<String, String> expectedLatest = new HashMap<>();
        for (int i = 0; i < 12; i++) {
            String key = "key-" + (i % 4);
            String value = "initial-" + i;
            assertEquals(PutMessageStatus.PUT_OK, append(current, i, key, value));
            expectedLatest.put(key, value);
        }

        long maxInitialLogOffset = clog.getLog().getMappedFiles().stream()
            .mapToLong(MappedFile::getFileFromOffset)
            .max()
            .orElse(-1L);

        CompactionLog.ProcessFileList compactFiles = clog.getCompactionFile();
        assertNotNull(compactFiles);

        CountDownLatch writerSettled = new CountDownLatch(1);
        ObservablePutMessageLock observablePutLock = new ObservablePutMessageLock(writerSettled);
        GateablePutMessageLock gateableReadLock = new GateablePutMessageLock();
        FieldUtils.writeField(clog, "putMessageLock", observablePutLock, true);
        FieldUtils.writeField(clog, "readMessageLock", gateableReadLock, true);
        gateableReadLock.arm();

        AtomicReference<Throwable> replaceError = new AtomicReference<>();
        Thread replacer = new Thread(() -> {
            try {
                clog.compactAndReplace(compactFiles);
            } catch (Throwable t) {
                replaceError.set(t);
            }
        }, "compaction-swapper");
        Thread writer = new Thread(() -> {
            try {
                for (int j = 0; j < 12; j++) {
                    int queueOffset = 12 + j;
                    String key = "key-" + (queueOffset % 4);
                    String value = "race-" + queueOffset;
                    assertEquals(PutMessageStatus.PUT_OK, append(current, queueOffset, key, value));
                    expectedLatest.put(key, value);
                }
            } catch (Throwable t) {
                replaceError.compareAndSet(null, t);
            } finally {
                writerSettled.countDown();
            }
        }, "compaction-roll-writer");

        try {
            replacer.start();
            assertTrue("replaceFiles did not reach the read lock",
                gateableReadLock.awaitEntered(10, TimeUnit.SECONDS));
            writer.start();
            // Old code snapshots live files before the read lock, so the writer rolls a new file
            // while replacement is paused. Fixed code takes the put lock first and blocks the writer.
            assertTrue("writer neither completed nor contended on put lock",
                writerSettled.await(10, TimeUnit.SECONDS));
            gateableReadLock.release();
        } finally {
            gateableReadLock.release();
            replacer.join(15000);
            writer.join(15000);
        }

        assertFalse("replacer thread did not finish", replacer.isAlive());
        assertFalse("writer thread did not finish", writer.isAlive());
        assertNull("replacement failed: " + replaceError.get(), replaceError.get());

        assertLiveListsHealthy();
        long maxFinalLogOffset = clog.getLog().getMappedFiles().stream()
            .mapToLong(MappedFile::getFileFromOffset)
            .max()
            .orElse(-1L);
        assertTrue("writer should have rolled a new log file",
            maxFinalLogOffset > maxInitialLogOffset);
        assertEquals(expectedLatest, latestValues(readAllMessages()));
    }

    @Test
    public void testNormalCompactionReplacesOldFilesAndKeepsLatestValues() throws Throwable {
        assertTrue(FieldUtils.readField(clog, "putMessageLock", true) instanceof PutMessageSpinLock);
        assertTrue(FieldUtils.readField(clog, "readMessageLock", true) instanceof PutMessageSpinLock);
        CompactionLog.TopicPartitionLog current = currentLog();
        Map<String, String> expectedLatest = new HashMap<>();
        for (int i = 0; i < 12; i++) {
            String key = "key-" + (i % 3);
            String value = "initial-" + i;
            assertEquals(PutMessageStatus.PUT_OK, append(current, i, key, value));
            expectedLatest.put(key, value);
        }

        int beforeCompactionMessages = readAllMessages().size();
        List<MappedFile> oldLogFiles = new ArrayList<>(clog.getLog().getMappedFiles());
        CompactionLog.ProcessFileList compactFiles = clog.getCompactionFile();
        assertNotNull(compactFiles);

        clog.compactAndReplace(compactFiles);

        assertLiveListsHealthy();
        Set<MappedFile> liveFiles = new HashSet<>(clog.getLog().getMappedFiles());
        for (MappedFile oldFile : oldLogFiles) {
            if (compactFiles.toCompactFiles.contains(oldFile)) {
                assertFalse("compacted old file should have been replaced", liveFiles.contains(oldFile));
            }
        }
        List<ReadMessage> messages = readAllMessages();
        assertTrue("compaction should drop superseded values",
            messages.size() < beforeCompactionMessages);
        assertEquals(expectedLatest, latestValues(messages));
        assertNoDeleteFiles(compactionRoot);
    }

    private CompactionLog.TopicPartitionLog currentLog() throws IllegalAccessException {
        return (CompactionLog.TopicPartitionLog) FieldUtils.readField(clog, "current", true);
    }

    private PutMessageStatus append(CompactionLog.TopicPartitionLog tpLog, long queueOffset,
        String key, String value) throws Exception {
        ByteBuffer buffer = buildMessageBuffer(key, value, queueOffset);
        CompletableFuture<PutMessageResult> future = clog.asyncPutMessage(buffer, TOPIC, QUEUE_ID,
            queueOffset, "msg-" + queueOffset, key, 0L, System.currentTimeMillis(), tpLog);
        PutMessageResult result = future.get(10, TimeUnit.SECONDS);
        return result.getPutMessageStatus();
    }

    private ByteBuffer buildMessageBuffer(String key, String value, long queueOffset) {
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(TOPIC);
        msg.setTags("tag");
        msg.setKeys(key);
        msg.setBody(value.getBytes(StandardCharsets.UTF_8));
        msg.setQueueId(QUEUE_ID);
        msg.setSysFlag(0);
        msg.setBornTimestamp(System.currentTimeMillis());
        msg.setStoreHost(storeHost);
        msg.setBornHost(bornHost);
        msg.setQueueOffset(queueOffset);
        msg.setPropertiesString(MessageDecoder.messageProperties2String(msg.getProperties()));
        encoder.encode(msg);
        return encoder.getEncoderBuffer();
    }

    private void assertLiveListsHealthy() {
        List<MappedFile> logFiles = clog.getLog().getMappedFiles();
        List<MappedFile> cqFiles = clog.getCQ().getMappedFileQueue().getMappedFiles();
        assertFalse("live log file list must not be empty", logFiles.isEmpty());
        assertFalse("live consume queue file list must not be empty", cqFiles.isEmpty());
        assertFileOffsetsStrictlyIncreasing(logFiles);
        assertFileOffsetsStrictlyIncreasing(cqFiles);
        assertEquals(logFiles.size(), logFiles.stream().map(MappedFile::getFileName).distinct().count());
        assertEquals(cqFiles.size(), cqFiles.stream().map(MappedFile::getFileName).distinct().count());
    }

    private void assertFileOffsetsStrictlyIncreasing(List<MappedFile> files) {
        long previous = Long.MIN_VALUE;
        for (MappedFile file : files) {
            assertTrue("file offsets must be strictly increasing: " + files,
                file.getFileFromOffset() > previous);
            previous = file.getFileFromOffset();
        }
    }

    private List<ReadMessage> readAllMessages() {
        List<ReadMessage> messages = new ArrayList<>();
        long offset = 0;
        for (int i = 0; i < 1000; i++) {
            GetMessageResult result = clog.getMessage("group", TOPIC, QUEUE_ID, offset, 10000,
                16 * 1024 * 1024);
            try {
                if (result.getStatus() == GetMessageStatus.FOUND) {
                    for (SelectMappedBufferResult smb : result.getMessageMapedList()) {
                        MessageExt msg = MessageDecoder.decode(smb.getByteBuffer().duplicate(), true, false);
                        if (msg != null) {
                            messages.add(new ReadMessage(msg.getKeys(),
                                new String(msg.getBody(), StandardCharsets.UTF_8)));
                        }
                    }
                }
                long next = result.getNextBeginOffset();
                long max = result.getMaxOffset();
                if (next <= offset || next >= max) {
                    break;
                }
                offset = next;
            } finally {
                result.release();
            }
        }
        return messages;
    }

    private Map<String, String> latestValues(List<ReadMessage> messages) {
        Map<String, String> latest = new HashMap<>();
        for (ReadMessage message : messages) {
            latest.put(message.key, message.body);
        }
        return latest;
    }

    private void assertNoDeleteFiles(Path root) throws IOException {
        List<Path> deleteFiles = Files.walk(root)
            .filter(Files::isRegularFile)
            .filter(path -> path.getFileName().toString().endsWith(".delete"))
            .collect(Collectors.toList());
        assertTrue("destroyed files should not remain: " + deleteFiles, deleteFiles.isEmpty());
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class ReadMessage {
        private final String key;
        private final String body;

        private ReadMessage(String key, String body) {
            this.key = key;
            this.body = body;
        }
    }

    private static final class ObservablePutMessageLock implements PutMessageLock {
        private final AtomicBoolean locked = new AtomicBoolean(false);
        private final CountDownLatch contendedOrDone;

        private ObservablePutMessageLock(CountDownLatch contendedOrDone) {
            this.contendedOrDone = contendedOrDone;
        }

        @Override
        public void lock() {
            if (!locked.compareAndSet(false, true)) {
                contendedOrDone.countDown();
                while (!locked.compareAndSet(false, true)) {
                    Thread.yield();
                }
            }
        }

        @Override
        public void unlock() {
            locked.set(false);
        }
    }

    private static final class GateablePutMessageLock implements PutMessageLock {
        private final ReentrantLock delegate = new ReentrantLock();
        private final AtomicBoolean armed = new AtomicBoolean(false);
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private void arm() {
            armed.set(true);
        }

        private boolean awaitEntered(long timeout, TimeUnit unit) throws InterruptedException {
            return entered.await(timeout, unit);
        }

        private void release() {
            release.countDown();
        }

        @Override
        public void lock() {
            delegate.lock();
            if (armed.compareAndSet(true, false)) {
                entered.countDown();
                awaitUninterruptibly(release);
            }
        }

        @Override
        public void unlock() {
            delegate.unlock();
        }
    }

    private static final class GateableMappedFileQueue extends MappedFileQueue {
        private final GateableMappedFileList gatedFiles;
        private final AtomicBoolean armed = new AtomicBoolean(false);
        private final CountDownLatch clearEntered = new CountDownLatch(1);
        private final CountDownLatch clearRelease = new CountDownLatch(1);

        private GateableMappedFileQueue(String storePath, int mappedFileSize) {
            super(storePath, mappedFileSize, null);
            this.gatedFiles = new GateableMappedFileList(super.getMappedFiles(), this);
        }

        private void armClearGate() {
            armed.set(true);
        }

        private boolean awaitClearEntered(long timeout, TimeUnit unit) throws InterruptedException {
            return clearEntered.await(timeout, unit);
        }

        private void releaseClearGate() {
            clearRelease.countDown();
        }

        private void onClear() {
            if (armed.compareAndSet(true, false)) {
                clearEntered.countDown();
                awaitUninterruptibly(clearRelease);
            }
        }

        @Override
        public List<MappedFile> getMappedFiles() {
            return gatedFiles;
        }
    }

    private static final class GateableMappedFileList extends AbstractList<MappedFile> {
        private final List<MappedFile> delegate;
        private final GateableMappedFileQueue owner;

        private GateableMappedFileList(List<MappedFile> delegate,
            GateableMappedFileQueue owner) {
            this.delegate = delegate;
            this.owner = owner;
        }

        @Override
        public MappedFile get(int index) {
            return delegate.get(index);
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public MappedFile set(int index, MappedFile element) {
            return delegate.set(index, element);
        }

        @Override
        public void add(int index, MappedFile element) {
            delegate.add(index, element);
        }

        @Override
        public MappedFile remove(int index) {
            return delegate.remove(index);
        }

        @Override
        public boolean addAll(Collection<? extends MappedFile> collection) {
            return delegate.addAll(collection);
        }

        @Override
        public boolean addAll(int index, Collection<? extends MappedFile> collection) {
            return delegate.addAll(index, collection);
        }

        @Override
        public void clear() {
            delegate.clear();
            owner.onClear();
        }
    }
}
