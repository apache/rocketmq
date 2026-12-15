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

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.rocketmq.broker.config.v1.RocksDBOffsetSerializeWrapper;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SingleQueueOffsetMapTest {

    private static final JSONWriter.Feature[] SERIALIZE_FEATURES = {JSONWriter.Feature.BrowserCompatible};

    @Test
    public void emptyMapBehavior() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        assertThat(offsets.size()).isZero();
        assertThat(offsets.isEmpty()).isTrue();
        assertThat(offsets.get(0)).isNull();
        assertThat(offsets.remove(0)).isNull();
        assertThat(offsets.entrySet()).isEmpty();
        assertThat(offsets.keySet()).isEmpty();
        assertThat(offsets.values()).isEmpty();
    }

    @Test
    public void putGetRemoveOnQueueZero() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        assertThat(offsets.put(0, 5L)).isNull();
        assertThat(offsets.get(0)).isEqualTo(5L);
        assertThat(offsets.size()).isEqualTo(1);
        assertThat(offsets.containsKey(0)).isTrue();
        assertThat(offsets.containsValue(5L)).isTrue();
        assertThat(offsets.put(0, 7L)).isEqualTo(5L);
        assertThat(offsets.get(0)).isEqualTo(7L);
        assertThat(offsets.remove(0)).isEqualTo(7L);
        assertThat(offsets.isEmpty()).isTrue();
    }

    @Test
    public void rejectsNonZeroQueueId() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        assertThatThrownBy(() -> offsets.put(1, 6L)).isInstanceOf(IllegalStateException.class);
        assertThat(offsets.get(1)).isNull();
        assertThat(offsets.size()).isEqualTo(1);

        ConcurrentMap<Integer, Long> source = new ConcurrentHashMap<>();
        source.put(1, 6L);
        assertThatThrownBy(() -> new SingleQueueOffsetMap(source)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void rejectsNullKeyAndValue() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        assertThatThrownBy(() -> offsets.get(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.put(0, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.put(null, 1L)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.remove(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.containsKey(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.containsValue(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.remove(null, 1L)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> offsets.remove(0, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    public void viewsAreSnapshotsAndIteratorRemovalWritesBack() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        Iterator<Map.Entry<Integer, Long>> it = offsets.entrySet().iterator();
        Map.Entry<Integer, Long> entry = it.next();
        assertThat(entry.getKey()).isZero();
        assertThat(entry.getValue()).isEqualTo(5L);
        offsets.put(0, 9L);
        assertThat(entry.getValue()).isEqualTo(5L);
        it.remove();
        assertThat(offsets.isEmpty()).isTrue();
    }

    @Test
    public void entrySetRemovesOnlyMatchingEntries() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        Map.Entry<Integer, Long> staleEntry = offsets.entrySet().iterator().next();
        offsets.put(0, 9L);

        assertThat(offsets.entrySet().remove(staleEntry)).isFalse();
        assertThat(offsets.entrySet().remove(new SimpleImmutableEntry<>(1, 9L))).isFalse();
        assertThat(offsets.entrySet().remove(new SimpleImmutableEntry<>(null, 9L))).isFalse();
        assertThat(offsets.entrySet().remove(new SimpleImmutableEntry<>(0, null))).isFalse();
        assertThat(offsets.entrySet().remove(null)).isFalse();
        assertThat(offsets.get(0)).isEqualTo(9L);
        assertThat(offsets.entrySet().remove(new SimpleImmutableEntry<>(0, 9L))).isTrue();
        assertThat(offsets.isEmpty()).isTrue();
    }

    @Test
    public void entrySetRemovalDoesNotDropAnUpdatedOffset() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        Map.Entry<Integer, Long> entry = new SimpleImmutableEntry<Integer, Long>(0, 5L) {
            @Override
            public Long getValue() {
                offsets.put(0, 9L);
                return super.getValue();
            }

            @Override
            public boolean equals(Object other) {
                getValue();
                return super.equals(other);
            }

            @Override
            public int hashCode() {
                return super.hashCode();
            }
        };

        assertThat(offsets.entrySet().remove(entry)).isFalse();
        assertThat(offsets.get(0)).isEqualTo(9L);
    }

    @Test
    public void valuesViewRemovalWritesBack() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        Iterator<Long> it = offsets.values().iterator();
        assertThat(it.next()).isEqualTo(5L);
        it.remove();
        assertThat(offsets.isEmpty()).isTrue();

        offsets.put(0, 6L);
        assertThat(offsets.values().remove(6L)).isTrue();
        assertThat(offsets.isEmpty()).isTrue();

        offsets.put(0, 7L);
        offsets.values().clear();
        assertThat(offsets.isEmpty()).isTrue();
    }

    @Test
    public void snapshotEntrySetValueWritesBackAndReturnsPreviousEntryValue() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        Map.Entry<Integer, Long> entry = offsets.entrySet().iterator().next();
        offsets.put(0, 7L);
        assertThat(entry.setValue(9L)).isEqualTo(5L);
        assertThat(entry.getValue()).isEqualTo(9L);
        assertThat(offsets.get(0)).isEqualTo(9L);

        offsets.remove(0);
        assertThat(entry.setValue(11L)).isEqualTo(9L);
        assertThat(entry.getValue()).isEqualTo(11L);
        assertThat(offsets.get(0)).isEqualTo(11L);
    }

    @Test
    public void equalsHashCodeToStringMatchConcurrentHashMap() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        ConcurrentHashMap<Integer, Long> reference = new ConcurrentHashMap<>();
        reference.put(0, 5L);
        assertThat(offsets).isEqualTo(reference);
        assertThat(offsets.hashCode()).isEqualTo(reference.hashCode());
        assertThat(offsets.toString()).isEqualTo(reference.toString());

        SingleQueueOffsetMap empty = new SingleQueueOffsetMap();
        assertThat(empty).isEqualTo(new ConcurrentHashMap<Integer, Long>());
        assertThat(empty.hashCode()).isEqualTo(new ConcurrentHashMap<Integer, Long>().hashCode());
        assertThat(empty.toString()).isEqualTo(new ConcurrentHashMap<Integer, Long>().toString());
    }

    @Test
    public void serializationBytesMatchConcurrentHashMap() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 129L);
        ConcurrentHashMap<Integer, Long> reference = new ConcurrentHashMap<>(1, 1.0F);
        reference.put(0, 129L);
        assertThat(serialize(offsets)).isEqualTo(serialize(reference));

        SingleQueueOffsetMap large = new SingleQueueOffsetMap();
        large.put(0, Long.MAX_VALUE);
        ConcurrentHashMap<Integer, Long> largeReference = new ConcurrentHashMap<>(1, 1.0F);
        largeReference.put(0, Long.MAX_VALUE);
        assertThat(serialize(large)).isEqualTo(serialize(largeReference));

        assertThat(serialize(new SingleQueueOffsetMap()))
            .isEqualTo(serialize(new ConcurrentHashMap<Integer, Long>()));
    }

    @Test
    public void jsonRoundTripThroughWrapper() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 123456789012345L);
        byte[] bytes = serialize(offsets);
        RocksDBOffsetSerializeWrapper parsed = JSON.parseObject(bytes, RocksDBOffsetSerializeWrapper.class);
        SingleQueueOffsetMap restored = new SingleQueueOffsetMap(parsed.getOffsetTable());
        assertThat(restored).isEqualTo(offsets);
        assertThat(serialize(restored)).isEqualTo(bytes);
    }

    @Test
    public void concurrentPutKeepsOneEntry() throws Exception {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        int threads = 8;
        int perThread = 2000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int t = 0; t < threads; t++) {
            final int base = t * perThread;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        offsets.put(0, (long) (base + i));
                    }
                } catch (Throwable t2) {
                    failure.compareAndSet(null, t2);
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertThat(done.await(60, TimeUnit.SECONDS)).isTrue();
        pool.shutdownNow();
        assertThat(failure.get()).isNull();
        assertThat(offsets.size()).isEqualTo(1);
        assertThat(offsets.get(0)).isNotNull();
    }

    @Test
    public void atomicOperationsMatchConcurrentHashMap() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        assertThat(offsets.putIfAbsent(0, 5L)).isNull();
        assertThat(offsets.putIfAbsent(0, 7L)).isEqualTo(5L);
        assertThat(offsets.get(0)).isEqualTo(5L);

        assertThat(offsets.replace(0, 5L, 9L)).isTrue();
        assertThat(offsets.replace(0, 5L, 11L)).isFalse();
        assertThat(offsets.replace(0, 13L)).isEqualTo(9L);

        assertThat(offsets.remove(0, 13L)).isTrue();
        assertThat(offsets.remove(0, 13L)).isFalse();
        assertThat(offsets.isEmpty()).isTrue();

        assertThat(offsets.computeIfAbsent(0, key -> 21L)).isEqualTo(21L);
        assertThat(offsets.computeIfAbsent(0, key -> 23L)).isEqualTo(21L);
        assertThat(offsets.computeIfPresent(0, (key, old) -> old + 1)).isEqualTo(22L);
        assertThat(offsets.compute(0, (key, old) -> old == null ? 1L : old + 1)).isEqualTo(23L);
        assertThat(offsets.merge(0, 2L, Long::sum)).isEqualTo(25L);

        assertThat(offsets.computeIfPresent(0, (key, old) -> null)).isNull();
        assertThat(offsets.isEmpty()).isTrue();
        assertThat(offsets.compute(0, (key, old) -> null)).isNull();
        assertThat(offsets.isEmpty()).isTrue();
        assertThat(offsets.merge(0, 31L, (old, value) -> null)).isEqualTo(31L);
        assertThat(offsets.merge(0, 2L, (old, value) -> null)).isNull();
        assertThat(offsets.isEmpty()).isTrue();

        offsets.put(0, 41L);
        offsets.replaceAll((key, old) -> old + 1);
        assertThat(offsets.get(0)).isEqualTo(42L);
        assertThatThrownBy(() -> offsets.replaceAll((key, old) -> null)).isInstanceOf(NullPointerException.class);
        assertThat(offsets.get(0)).isEqualTo(42L);
        offsets.clear();
        offsets.replaceAll((key, old) -> {
            throw new AssertionError("replaceAll called the function on an empty map");
        });
    }

    @Test
    public void atomicOperationsRejectNonZeroQueueId() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        assertThatThrownBy(() -> offsets.putIfAbsent(1, 6L)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.replace(1, 5L, 6L)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.replace(1, 6L)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.computeIfAbsent(1, key -> 6L)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.computeIfPresent(1, (key, old) -> 6L))
            .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.compute(1, (key, old) -> 6L)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> offsets.merge(1, 6L, Long::sum)).isInstanceOf(IllegalStateException.class);
        assertThat(offsets.get(0)).isEqualTo(5L);
        assertThat(offsets.size()).isEqualTo(1);

        // Reads and deletions of a non-zero queueId behave as if the key were absent.
        assertThat(offsets.remove(1, 5L)).isFalse();
        assertThat(offsets.remove(1)).isNull();
        assertThat(offsets.containsKey(1)).isFalse();
    }

    @Test
    public void rejectsAbsentMarkerValue() {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        offsets.put(0, 5L);
        SingleQueueOffsetMap empty = new SingleQueueOffsetMap();

        assertThatThrownBy(() -> offsets.put(0, Long.MIN_VALUE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.putIfAbsent(0, Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.replace(0, 5L, Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.replace(0, Long.MIN_VALUE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.computeIfPresent(0, (key, old) -> Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.compute(0, (key, old) -> Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> offsets.replaceAll((key, old) -> Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> empty.computeIfAbsent(0, key -> Long.MIN_VALUE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> empty.merge(0, Long.MIN_VALUE, Long::sum))
            .isInstanceOf(IllegalArgumentException.class);

        ConcurrentMap<Integer, Long> source = new ConcurrentHashMap<>();
        source.put(0, Long.MIN_VALUE);
        assertThatThrownBy(() -> new SingleQueueOffsetMap(source)).isInstanceOf(IllegalArgumentException.class);

        assertThat(offsets.get(0)).isEqualTo(5L);
        assertThat(offsets.size()).isEqualTo(1);
        assertThat(empty.isEmpty()).isTrue();
    }

    @Test
    public void lockFreeReadsNeverObserveTornState() throws Exception {
        SingleQueueOffsetMap offsets = new SingleQueueOffsetMap();
        int writerThreads = 4;
        int readerThreads = 4;
        int rounds = 20000;
        ExecutorService pool = Executors.newFixedThreadPool(writerThreads + readerThreads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writerThreads + readerThreads);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int t = 0; t < writerThreads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < rounds; i++) {
                        offsets.put(0, (long) (i % 1000 + 1));
                        if (i % 100 == 0) {
                            offsets.remove(0);
                        }
                    }
                } catch (Throwable t2) {
                    failure.compareAndSet(null, t2);
                } finally {
                    done.countDown();
                }
            });
        }
        for (int t = 0; t < readerThreads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < rounds; i++) {
                        Long value = offsets.get(0);
                        if (value != null && (value < 1 || value > 1000)) {
                            throw new AssertionError("read an offset that was never written: " + value);
                        }
                    }
                } catch (Throwable t2) {
                    failure.compareAndSet(null, t2);
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertThat(done.await(60, TimeUnit.SECONDS)).isTrue();
        pool.shutdownNow();
        assertThat(failure.get()).isNull();
        assertThat(offsets.size()).isLessThanOrEqualTo(1);
    }

    private static byte[] serialize(ConcurrentMap<Integer, Long> offsets) {
        RocksDBOffsetSerializeWrapper wrapper = new RocksDBOffsetSerializeWrapper();
        wrapper.setOffsetTable(offsets);
        return JSON.toJSONBytes(wrapper, SERIALIZE_FEATURES);
    }
}
