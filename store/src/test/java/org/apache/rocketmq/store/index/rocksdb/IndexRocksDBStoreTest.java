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
package org.apache.rocketmq.store.index.rocksdb;

import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.rocksdb.MessageRocksDBStorage;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.rocksdb.RocksDB;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IndexRocksDBStoreTest {
    private static final long DAY = TimeUnit.DAYS.toMillis(1);
    private IndexRocksDBStore index;
    private MessageRocksDBStorage storage;

    @Before
    public void setUp() {
        MessageStore store = mock(MessageStore.class);
        MessageStoreConfig config = new MessageStoreConfig();
        config.setIndexRocksDBEnable(false);
        config.setMaxRocksDBIndexQueryDays(1);
        storage = mock(MessageRocksDBStorage.class);
        when(store.getMessageStoreConfig()).thenReturn(config);
        when(store.getMessageRocksDBStorage()).thenReturn(storage);
        index = new IndexRocksDBStore(store);
    }

    @Test
    public void testEndOnlyQueryEndsAtRequestedTime() {
        long end = 1700000000000L;
        assertThat(queryWindow(0, end)).containsExactly(end - DAY, end);
    }

    @Test
    public void testEndOnlyQueryNearEpochUsesPositiveStart() {
        assertThat(queryWindow(0, 1000)).containsExactly(1L, 1000L);
    }

    @Test
    public void testClientLookbackLongerThanBrokerLimitIsCapped() {
        long[] window = queryWindow(System.currentTimeMillis() - 3 * DAY, Long.MAX_VALUE);
        assertThat(window[1] - window[0]).isEqualTo(DAY);
    }

    @Test
    public void testFutureBeginIsRejectedForOpenEnd() {
        assertThat(index.queryOffset("topic", "key", 1, Long.MAX_VALUE - 1, Long.MAX_VALUE,
            MessageConst.INDEX_KEY_TYPE, null)).isNull();
    }

    @Test
    public void testBeginOnlyQueryStartsAtRequestedTime() {
        long before = System.currentTimeMillis();
        long begin = before - 60000;
        long[] window = queryWindow(begin, Long.MAX_VALUE);
        assertThat(window[0]).isEqualTo(begin);
        assertThat(window[1]).isBetween(before, System.currentTimeMillis());
    }

    @Test
    public void testUnboundedQueryUsesConfiguredWindow() {
        long before = System.currentTimeMillis();
        long[] window = queryWindow(0, Long.MAX_VALUE);
        assertThat(window[1]).isBetween(before, System.currentTimeMillis());
        assertThat(window[1] - window[0]).isEqualTo(DAY);
    }

    @Test
    public void testExplicitWindowAndLimit() {
        long end = 1700000000000L;
        assertThat(index.queryOffset("topic", "key", 1, end - DAY - 1, end, MessageConst.INDEX_KEY_TYPE, null)).isNull();
        assertThat(queryWindow(end - 5000, end)).containsExactly(end - 5000, end);
    }

    private long[] queryWindow(long begin, long end) {
        ArgumentCaptor<Long> startTime = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> endTime = ArgumentCaptor.forClass(Long.class);
        index.queryOffset("topic", "key", 1, begin, end, MessageConst.INDEX_KEY_TYPE, null);
        verify(storage).queryOffsetForIndex(eq(RocksDB.DEFAULT_COLUMN_FAMILY), eq("topic"), eq(MessageConst.INDEX_KEY_TYPE),
            eq("key"), startTime.capture(), endTime.capture(), eq(1), isNull());
        return new long[] {startTime.getValue(), endTime.getValue()};
    }
}
