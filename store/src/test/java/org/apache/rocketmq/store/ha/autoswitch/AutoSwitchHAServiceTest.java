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
package org.apache.rocketmq.store.ha.autoswitch;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.net.Socket;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.SystemClock;
import org.apache.rocketmq.remoting.protocol.EpochEntry;
import org.apache.rocketmq.store.CommitLog;
import org.apache.rocketmq.store.DefaultMessageStore;
import org.apache.rocketmq.store.PutMessageStatus;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.ha.HAConnectionState;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AutoSwitchHAServiceTest {

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testInvalidAckDoesNotShrinkSyncStateSet() throws Exception {
        DefaultMessageStore store = mockMessageStore(epochFilePath(), 0L);
        when(store.getSystemClock()).thenReturn(new SystemClock());
        store.getMessageStoreConfig().setHaListenPort(0);
        AutoSwitchHAService service = new AutoSwitchHAService();
        service.init(store);
        try {
            service.setLocalBrokerId(1L);
            assertTrue(service.changeToMaster(1));
            when(store.getMinPhyOffset()).thenReturn(80L);
            when(store.getMaxPhyOffset()).thenReturn(100L);
            Set<Long> replicas = new HashSet<>(Arrays.asList(1L, 2L));
            service.setSyncStateSet(replicas);
            service.start();

            try (Socket slave = new Socket("127.0.0.1", store.getMessageStoreConfig().getHaListenPort())) {
                slave.setSoTimeout(5000);
                DataOutputStream out = new DataOutputStream(slave.getOutputStream());
                out.writeInt(HAConnectionState.HANDSHAKE.ordinal());
                out.writeInt(0);
                out.writeLong(2L);
                DataInputStream in = new DataInputStream(slave.getInputStream());
                in.readFully(new byte[AutoSwitchHAConnection.HANDSHAKE_HEADER_SIZE + AutoSwitchHAConnection.EPOCH_ENTRY_SIZE]);

                // A replica can already be in the SyncStateSet when its first report is below the retained log.
                CommitLog.GroupCommitRequest firstRequest = new CommitLog.GroupCommitRequest(100, 1000, MixAll.ALL_ACK_IN_SYNC_STATE_SET);
                service.putRequest(firstRequest);
                out.writeInt(HAConnectionState.TRANSFER.ordinal());
                out.writeLong(70L);
                assertEquals(PutMessageStatus.FLUSH_SLAVE_TIMEOUT, firstRequest.future().get(5, TimeUnit.SECONDS));
                assertEquals(0L, service.getPush2SlaveMaxOffset().get());
                assertEquals(replicas, service.getSyncStateSet());

                out.writeInt(HAConnectionState.TRANSFER.ordinal());
                out.writeLong(80L);
                await().atMost(5, TimeUnit.SECONDS).until(() -> service.getPush2SlaveMaxOffset().get() == 80L);
                CommitLog.GroupCommitRequest request = new CommitLog.GroupCommitRequest(100, 1000, MixAll.ALL_ACK_IN_SYNC_STATE_SET);
                service.putRequest(request);

                // No data was sent after 80. The next valid heartbeat must still be processed.
                out.writeInt(HAConnectionState.TRANSFER.ordinal());
                out.writeLong(90L);
                out.writeInt(HAConnectionState.TRANSFER.ordinal());
                out.writeLong(80L);
                assertEquals(PutMessageStatus.FLUSH_SLAVE_TIMEOUT, request.future().get(5, TimeUnit.SECONDS));
                verify(store, timeout(5000).times(2)).setConfirmOffset(80L);
                assertEquals(80L, service.getPush2SlaveMaxOffset().get());
                assertEquals(replicas, service.getSyncStateSet());
            }
            await().atMost(5, TimeUnit.SECONDS).until(() -> service.getConnectionCount().get() == 0);
        } finally {
            service.shutdown();
        }
    }

    @Test
    public void testChangeToMasterWithSameEpochKeepsOriginalStartOffset() throws Exception {
        final String epochFilePath = epochFilePath();

        AutoSwitchHAService haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 0L));
        try {
            assertTrue(haService.changeToMaster(1));
            assertEpochEntry(haService, 1, 0L);
        } finally {
            haService.shutdown();
        }

        // Simulate the broker restart: the epoch file is recovered from disk and the broker is elected
        // as the master again with the same epoch, while the commitlog has grown to 5802.
        haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 5802L));
        try {
            assertTrue(haService.changeToMaster(1));
            assertEpochEntry(haService, 1, 0L);
        } finally {
            haService.shutdown();
        }
    }

    @Test
    public void testChangeToMasterWithNewEpochAppendsEntryAtMaxPhyOffset() throws Exception {
        final String epochFilePath = epochFilePath();

        AutoSwitchHAService haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 0L));
        try {
            assertTrue(haService.changeToMaster(1));
        } finally {
            haService.shutdown();
        }

        haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 5802L));
        try {
            assertTrue(haService.changeToMaster(2));
            final List<EpochEntry> epochEntries = haService.getEpochEntries();
            assertEquals(2, epochEntries.size());
            assertEquals(1, epochEntries.get(0).getEpoch());
            assertEquals(0L, epochEntries.get(0).getStartOffset());
            assertEquals(2, epochEntries.get(1).getEpoch());
            assertEquals(5802L, epochEntries.get(1).getStartOffset());
        } finally {
            haService.shutdown();
        }
    }

    @Test
    public void testChangeToMasterWhenLastRoleIsMasterWithSameEpochKeepsOriginalStartOffset() throws Exception {
        final String epochFilePath = epochFilePath();

        AutoSwitchHAService haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 0L));
        try {
            assertTrue(haService.changeToMaster(1));
        } finally {
            haService.shutdown();
        }

        haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 5802L));
        try {
            assertTrue(haService.changeToMasterWhenLastRoleIsMaster(1));
            assertEpochEntry(haService, 1, 0L);
        } finally {
            haService.shutdown();
        }
    }

    @Test
    public void testChangeToMasterRewritesEpochWhenStartOffsetExceedsMaxPhyOffset() throws Exception {
        final String epochFilePath = epochFilePath();

        final DefaultMessageStore messageStore = mockMessageStore(epochFilePath, 0L);
        AutoSwitchHAService haService = new AutoSwitchHAService();
        haService.init(messageStore);
        try {
            assertTrue(haService.changeToMaster(1));
            when(messageStore.getMaxPhyOffset()).thenReturn(5000L);
            assertTrue(haService.changeToMaster(2));
            final EpochEntry secondEntry = haService.getEpochEntries().get(1);
            assertEquals(2, secondEntry.getEpoch());
            assertEquals(5000L, secondEntry.getStartOffset());
        } finally {
            haService.shutdown();
        }

        // Restart after an unclean shutdown: the commitlog recovers to 4800, before the recorded epoch start,
        // so the recorded entry must be rewritten instead of being reused.
        haService = new AutoSwitchHAService();
        haService.init(mockMessageStore(epochFilePath, 4800L));
        try {
            assertTrue(haService.changeToMaster(2));
            final List<EpochEntry> epochEntries = haService.getEpochEntries();
            assertEquals(2, epochEntries.size());
            assertEquals(1, epochEntries.get(0).getEpoch());
            assertEquals(0L, epochEntries.get(0).getStartOffset());
            assertEquals(2, epochEntries.get(1).getEpoch());
            assertEquals(4800L, epochEntries.get(1).getStartOffset());
        } finally {
            haService.shutdown();
        }
    }

    private String epochFilePath() {
        return new File(tempFolder.getRoot(), "EpochFileCache").getAbsolutePath();
    }

    private DefaultMessageStore mockMessageStore(final String epochFilePath, final long maxPhyOffset) {
        final DefaultMessageStore messageStore = mock(DefaultMessageStore.class);
        final MessageStoreConfig messageStoreConfig = new MessageStoreConfig();
        messageStoreConfig.setStorePathEpochFile(epochFilePath);
        when(messageStore.getMessageStoreConfig()).thenReturn(messageStoreConfig);
        when(messageStore.getBrokerConfig()).thenReturn(new BrokerConfig());
        when(messageStore.getMaxPhyOffset()).thenReturn(maxPhyOffset);
        return messageStore;
    }

    private void assertEpochEntry(final AutoSwitchHAService haService, final int epoch, final long startOffset) {
        final List<EpochEntry> epochEntries = haService.getEpochEntries();
        assertEquals(1, epochEntries.size());
        assertEquals(epoch, epochEntries.get(0).getEpoch());
        assertEquals(startOffset, epochEntries.get(0).getStartOffset());
    }
}