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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.rocketmq.store.MessageFilter;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.Before;
import org.junit.Test;

import static org.apache.rocketmq.store.queue.RocksDBConsumeQueueTable.CQ_UNIT_SIZE;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RocksDBConsumeQueueEstimationTest {
    private static final String TOPIC = "TestTopic";
    private static final long LARGE_RANGE = (long) Integer.MAX_VALUE + 1;
    private final MessageStoreConfig config = new MessageStoreConfig();
    private final RocksDBConsumeQueueStore store = mock(RocksDBConsumeQueueStore.class);
    private final MessageFilter filter = mock(MessageFilter.class);
    private final RocksDBConsumeQueue queue = new RocksDBConsumeQueue(config, store, TOPIC, 0);

    @Before
    public void setUp() throws Exception {
        config.setMaxConsumeQueueScan(4);
        config.setSampleCountThreshold(2);
        config.setIteratorWhenUseRocksdbConsumeQueue(true);
        when(store.get(TOPIC, 0, 0L)).thenReturn(ByteBuffer.allocate(CQ_UNIT_SIZE));
        when(store.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(4L);
        when(store.rangeQuery(TOPIC, 0, 0L, 2)).thenReturn(batch());
        when(filter.isMatchedByConsumeQueue(anyLong(), any())).thenReturn(true);
    }

    @Test
    public void testEstimateBeyondIntegerRange() throws Exception {
        when(store.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(LARGE_RANGE);
        when(store.rangeQuery(TOPIC, 0, 2L, 2)).thenReturn(batch());
        assertEquals(LARGE_RANGE, queue.estimateMessageCount(0, LARGE_RANGE, filter));
    }

    @Test
    public void testEstimateWhenRangeWouldWrapToOne() throws Exception {
        long range = (1L << 32) + 1;
        when(store.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(range);
        when(store.rangeQuery(TOPIC, 0, 2L, 2)).thenReturn(batch());
        when(filter.isMatchedByConsumeQueue(anyLong(), any())).thenReturn(true, false, true, false);
        assertEquals(range / 2, queue.estimateMessageCount(0, range, filter));
    }

    @Test
    public void testSmallSampleInLargeQueue() throws Exception {
        when(store.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(LARGE_RANGE);
        assertEquals(2, queue.estimateMessageCount(0, 2, filter));
        verify(store).rangeQuery(TOPIC, 0, 0L, 2);
    }

    @Test
    public void testEstimateFromSingleBatch() {
        config.setIteratorWhenUseRocksdbConsumeQueue(false);
        when(filter.isMatchedByConsumeQueue(anyLong(), any())).thenReturn(true, false);
        assertEquals(2, queue.estimateMessageCount(0, 4, filter));
    }

    @Test
    public void testEmptyBatchIsNotAZeroMatch() throws Exception {
        config.setIteratorWhenUseRocksdbConsumeQueue(false);
        when(store.rangeQuery(TOPIC, 0, 0L, 2)).thenReturn(Collections.emptyList());
        assertEquals(-1, queue.estimateMessageCount(0, 4, filter));
    }

    @Test
    public void testFailedReadAfterPartialSample() throws Exception {
        when(filter.isMatchedByConsumeQueue(anyLong(), any())).thenReturn(true, false);
        when(store.rangeQuery(TOPIC, 0, 2L, 2)).thenReturn(Collections.emptyList());
        assertEquals(-1, queue.estimateMessageCount(0, 4, filter));
    }

    @Test
    public void testNoMatches() {
        when(filter.isMatchedByConsumeQueue(anyLong(), any())).thenReturn(false);
        assertEquals(0, queue.estimateMessageCount(0, 2, filter));
    }

    private List<ByteBuffer> batch() {
        return Arrays.asList(ByteBuffer.allocate(CQ_UNIT_SIZE), ByteBuffer.allocate(CQ_UNIT_SIZE));
    }
}
