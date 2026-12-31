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

package org.apache.rocketmq.store.ha;

import org.apache.rocketmq.store.DefaultMessageStore;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class HAReplicationProgressTest {
    private final DefaultMessageStore store = mock(DefaultMessageStore.class);

    @Test
    public void testInitialReportUsesRetainedLogAndHandshakeSnapshot() throws Exception {
        when(store.getMinPhyOffset()).thenReturn(10L);
        when(store.getMaxPhyOffset()).thenReturn(50L);
        HAReplicationProgress progress = new HAReplicationProgress(-1);
        assertFalse(progress.acknowledge(0, store));
        assertFalse(progress.writeHandshake(40, () -> false));
        assertFalse(progress.acknowledge(10, store));
        assertTrue(progress.writeHandshake(40, () -> true));
        assertFalse(progress.acknowledge(-1, store));
        assertFalse(progress.acknowledge(9, store));
        assertFalse(progress.acknowledge(41, store));
        assertEquals(-1, progress.getAckOffset());
        assertTrue(progress.acknowledge(40, store));
        assertTrue(progress.writeHandshake(50, () -> true));
        assertFalse(progress.acknowledge(50, store));
    }

    @Test
    public void testOnlyCompletedWritesAdvanceTheBound() throws Exception {
        when(store.getMaxPhyOffset()).thenReturn(100L);
        HAReplicationProgress progress = new HAReplicationProgress(100);
        assertTrue(progress.acknowledge(10, store));
        assertFalse(progress.acknowledge(11, store));
        assertTrue(progress.acknowledge(10, store));
        assertFalse(progress.writeFrame(30, () -> false));
        assertFalse(progress.acknowledge(30, store));
        assertEquals(10, progress.getAckOffset());
        assertTrue(progress.writeFrame(30, () -> true));
        assertTrue(progress.acknowledge(30, store));
        assertFalse(progress.acknowledge(29, store));
        assertFalse(progress.acknowledge(Long.MAX_VALUE, store));
        assertEquals(30, progress.getAckOffset());
    }

    @Test
    public void testEmptySlaveCanStartAtLastFile() throws Exception {
        when(store.getMinPhyOffset()).thenReturn(10L);
        when(store.getMaxPhyOffset()).thenReturn(50L);
        HAReplicationProgress progress = new HAReplicationProgress(50);
        assertTrue(progress.acknowledge(0, store));
        assertTrue(progress.writeFrame(-1, () -> true));
        progress.startTransfer(40);
        assertTrue(progress.acknowledge(0, store));
        assertFalse(progress.acknowledge(40, store));
        assertTrue(progress.writeFrame(40, () -> true));
        assertTrue(progress.acknowledge(40, store));
        assertEquals(0, progress.getAckOffset());
        assertTrue(progress.writeFrame(50, () -> true));
        assertTrue(progress.acknowledge(40, store));
        assertEquals(0, progress.getAckOffset());
        assertFalse(progress.acknowledge(39, store));
        assertTrue(progress.acknowledge(50, store));
        assertEquals(50, progress.getAckOffset());
    }

    @Test
    public void testTruncationRequiresNewSession() throws Exception {
        when(store.getMaxPhyOffset()).thenReturn(50L);
        HAReplicationProgress progress = new HAReplicationProgress(50);
        assertTrue(progress.acknowledge(40, store));
        assertTrue(progress.writeFrame(50, () -> true));
        when(store.getMaxPhyOffset()).thenReturn(30L);
        assertFalse(progress.acknowledge(50, store));
        assertFalse(progress.acknowledge(30, store));
        assertEquals(40, progress.getAckOffset());
        assertTrue(new HAReplicationProgress(30).acknowledge(30, store));
    }
}
