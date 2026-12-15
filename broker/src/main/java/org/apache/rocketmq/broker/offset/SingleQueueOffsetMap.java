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

import java.util.AbstractCollection;
import java.util.AbstractSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Queue offsets of one LiteTopic consumer group. LiteTopic offsets always live on queue 0, so the
 * offset is inlined into a single volatile slot instead of being stored in a per-entry map object,
 * node, bucket array and cached entry-set view.
 *
 * <p>The slot holds {@link #ABSENT_OFFSET} while no offset is mapped. Reading it is a single
 * volatile read, so {@code get}, {@code containsKey}, {@code containsValue}, {@code size},
 * {@code isEmpty} and the view snapshots are lock-free and never observe a half-updated state. Every
 * write and every read-modify-write operation is synchronized and therefore atomic. Remapping
 * functions must not modify this map.
 *
 * <p>Reads and deletions of a non-zero queueId behave as if the key were absent; every write to a
 * non-zero queueId fails fast with {@link IllegalStateException}, because silently accepting it
 * would break the single-queue invariant and hide a lost offset. {@link #ABSENT_OFFSET} is reserved
 * as the absent marker, so writing it fails fast with {@link IllegalArgumentException} instead of
 * silently dropping the offset.
 */
public final class SingleQueueOffsetMap implements ConcurrentMap<Integer, Long> {

    private static final int SINGLE_QUEUE_ID = 0;

    /**
     * Marker of an unmapped slot, not a storable offset.
     */
    private static final long ABSENT_OFFSET = Long.MIN_VALUE;

    private volatile long offset = ABSENT_OFFSET;

    public SingleQueueOffsetMap() {
    }

    public SingleQueueOffsetMap(Map<Integer, Long> source) {
        putAll(source);
    }

    @Override
    public Long get(Object key) {
        Objects.requireNonNull(key);
        long current = offset;
        return current != ABSENT_OFFSET && Objects.equals(key, SINGLE_QUEUE_ID) ? current : null;
    }

    @Override
    public synchronized Long put(Integer key, Long value) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        requireQueueId(key);
        long stored = requireStorable(value);
        long previous = offset;
        offset = stored;
        return previous == ABSENT_OFFSET ? null : previous;
    }

    @Override
    public synchronized Long remove(Object key) {
        Objects.requireNonNull(key);
        long previous = offset;
        if (previous == ABSENT_OFFSET || !Objects.equals(key, SINGLE_QUEUE_ID)) {
            return null;
        }
        offset = ABSENT_OFFSET;
        return previous;
    }

    @Override
    public boolean containsKey(Object key) {
        Objects.requireNonNull(key);
        return offset != ABSENT_OFFSET && Objects.equals(key, SINGLE_QUEUE_ID);
    }

    @Override
    public boolean containsValue(Object value) {
        Objects.requireNonNull(value);
        long current = offset;
        return current != ABSENT_OFFSET && Objects.equals(current, value);
    }

    @Override
    public int size() {
        return offset == ABSENT_OFFSET ? 0 : 1;
    }

    @Override
    public boolean isEmpty() {
        return offset == ABSENT_OFFSET;
    }

    @Override
    public synchronized void clear() {
        offset = ABSENT_OFFSET;
    }

    @Override
    public void putAll(Map<? extends Integer, ? extends Long> m) {
        for (Map.Entry<? extends Integer, ? extends Long> entry : m.entrySet()) {
            put(entry.getKey(), entry.getValue());
        }
    }

    @Override
    public synchronized Long putIfAbsent(Integer key, Long value) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        requireQueueId(key);
        long stored = requireStorable(value);
        long previous = offset;
        if (previous != ABSENT_OFFSET) {
            return previous;
        }
        offset = stored;
        return null;
    }

    @Override
    public synchronized boolean remove(Object key, Object value) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        long current = offset;
        if (current == ABSENT_OFFSET || !Objects.equals(key, SINGLE_QUEUE_ID)
            || !Objects.equals(current, value)) {
            return false;
        }
        offset = ABSENT_OFFSET;
        return true;
    }

    @Override
    public synchronized boolean replace(Integer key, Long oldValue, Long newValue) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(oldValue);
        Objects.requireNonNull(newValue);
        requireQueueId(key);
        long stored = requireStorable(newValue);
        long current = offset;
        if (current == ABSENT_OFFSET || !Objects.equals(current, oldValue)) {
            return false;
        }
        offset = stored;
        return true;
    }

    @Override
    public synchronized Long replace(Integer key, Long value) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        requireQueueId(key);
        long stored = requireStorable(value);
        long previous = offset;
        if (previous == ABSENT_OFFSET) {
            return null;
        }
        offset = stored;
        return previous;
    }

    @Override
    public synchronized Long computeIfAbsent(Integer key,
        Function<? super Integer, ? extends Long> mappingFunction) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(mappingFunction);
        requireQueueId(key);
        long current = offset;
        if (current != ABSENT_OFFSET) {
            return current;
        }
        Long newValue = mappingFunction.apply(key);
        if (newValue == null) {
            return null;
        }
        long stored = requireStorable(newValue);
        offset = stored;
        return stored;
    }

    @Override
    public synchronized Long computeIfPresent(Integer key,
        BiFunction<? super Integer, ? super Long, ? extends Long> remappingFunction) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(remappingFunction);
        requireQueueId(key);
        long current = offset;
        if (current == ABSENT_OFFSET) {
            return null;
        }
        Long newValue = remappingFunction.apply(key, current);
        if (newValue == null) {
            offset = ABSENT_OFFSET;
            return null;
        }
        long stored = requireStorable(newValue);
        offset = stored;
        return stored;
    }

    @Override
    public synchronized Long compute(Integer key,
        BiFunction<? super Integer, ? super Long, ? extends Long> remappingFunction) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(remappingFunction);
        requireQueueId(key);
        long current = offset;
        Long newValue = remappingFunction.apply(key, current == ABSENT_OFFSET ? null : current);
        if (newValue == null) {
            offset = ABSENT_OFFSET;
            return null;
        }
        long stored = requireStorable(newValue);
        offset = stored;
        return stored;
    }

    @Override
    public synchronized Long merge(Integer key, Long value,
        BiFunction<? super Long, ? super Long, ? extends Long> remappingFunction) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        Objects.requireNonNull(remappingFunction);
        requireQueueId(key);
        long current = offset;
        Long newValue = current == ABSENT_OFFSET ? value : remappingFunction.apply(current, value);
        if (newValue == null) {
            offset = ABSENT_OFFSET;
            return null;
        }
        long stored = requireStorable(newValue);
        offset = stored;
        return stored;
    }

    @Override
    public synchronized void replaceAll(BiFunction<? super Integer, ? super Long, ? extends Long> function) {
        Objects.requireNonNull(function);
        long current = offset;
        if (current == ABSENT_OFFSET) {
            return;
        }
        Long newValue = Objects.requireNonNull(function.apply(SINGLE_QUEUE_ID, current));
        offset = requireStorable(newValue);
    }

    @Override
    public Set<Map.Entry<Integer, Long>> entrySet() {
        return new AbstractSet<Map.Entry<Integer, Long>>() {
            @Override
            public boolean remove(Object o) {
                if (!(o instanceof Map.Entry)) {
                    return false;
                }
                Map.Entry<?, ?> entry = (Map.Entry<?, ?>) o;
                Object key = entry.getKey();
                Object value = entry.getValue();
                return key != null && value != null && SingleQueueOffsetMap.this.remove(key, value);
            }

            @Override
            public Iterator<Map.Entry<Integer, Long>> iterator() {
                long snapshot = offset;
                Long value = snapshot == ABSENT_OFFSET ? null : snapshot;
                return new Iterator<Map.Entry<Integer, Long>>() {
                    private boolean consumed = value == null;
                    private Map.Entry<Integer, Long> current;

                    @Override
                    public boolean hasNext() {
                        return !consumed;
                    }

                    @Override
                    public Map.Entry<Integer, Long> next() {
                        if (consumed) {
                            throw new NoSuchElementException();
                        }
                        consumed = true;
                        current = new OffsetEntry(value);
                        return current;
                    }

                    @Override
                    public void remove() {
                        if (current == null) {
                            throw new IllegalStateException();
                        }
                        SingleQueueOffsetMap.this.remove(SINGLE_QUEUE_ID);
                        current = null;
                    }
                };
            }

            @Override
            public int size() {
                return SingleQueueOffsetMap.this.size();
            }
        };
    }

    @Override
    public Set<Integer> keySet() {
        return new AbstractSet<Integer>() {
            @Override
            public Iterator<Integer> iterator() {
                Iterator<Map.Entry<Integer, Long>> it = entrySet().iterator();
                return new Iterator<Integer>() {
                    @Override
                    public boolean hasNext() {
                        return it.hasNext();
                    }

                    @Override
                    public Integer next() {
                        return it.next().getKey();
                    }

                    @Override
                    public void remove() {
                        it.remove();
                    }
                };
            }

            @Override
            public int size() {
                return SingleQueueOffsetMap.this.size();
            }

            @Override
            public boolean contains(Object o) {
                return containsKey(o);
            }
        };
    }

    @Override
    public Collection<Long> values() {
        return new AbstractCollection<Long>() {
            @Override
            public Iterator<Long> iterator() {
                Iterator<Map.Entry<Integer, Long>> it = entrySet().iterator();
                return new Iterator<Long>() {
                    @Override
                    public boolean hasNext() {
                        return it.hasNext();
                    }

                    @Override
                    public Long next() {
                        return it.next().getValue();
                    }

                    @Override
                    public void remove() {
                        it.remove();
                    }
                };
            }

            @Override
            public int size() {
                return SingleQueueOffsetMap.this.size();
            }
        };
    }

    @Override
    public boolean equals(Object o) {
        if (o == this) {
            return true;
        }
        if (!(o instanceof Map)) {
            return false;
        }
        Map<?, ?> other = (Map<?, ?>) o;
        if (other.size() != size()) {
            return false;
        }
        Long value = get(SINGLE_QUEUE_ID);
        return value == null ? !other.containsKey(SINGLE_QUEUE_ID) : value.equals(other.get(SINGLE_QUEUE_ID));
    }

    @Override
    public int hashCode() {
        Long value = get(SINGLE_QUEUE_ID);
        return value == null ? 0 : Integer.hashCode(SINGLE_QUEUE_ID) ^ Long.hashCode(value);
    }

    @Override
    public String toString() {
        Long value = get(SINGLE_QUEUE_ID);
        return value == null ? "{}" : "{" + SINGLE_QUEUE_ID + "=" + value + "}";
    }

    private static void requireQueueId(Integer key) {
        if (key != SINGLE_QUEUE_ID) {
            throw new IllegalStateException("LiteTopic offset only lives on queue 0, got queueId=" + key);
        }
    }

    private static long requireStorable(long value) {
        if (value == ABSENT_OFFSET) {
            throw new IllegalArgumentException("LiteTopic offset must not be " + ABSENT_OFFSET
                + ", it marks an absent offset");
        }
        return value;
    }

    private final class OffsetEntry implements Map.Entry<Integer, Long> {
        private Long value;

        private OffsetEntry(Long value) {
            this.value = value;
        }

        @Override
        public Integer getKey() {
            return SINGLE_QUEUE_ID;
        }

        @Override
        public Long getValue() {
            return value;
        }

        @Override
        public Long setValue(Long newValue) {
            Objects.requireNonNull(newValue);
            Long previous = value;
            SingleQueueOffsetMap.this.put(SINGLE_QUEUE_ID, newValue);
            value = newValue;
            return previous;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Map.Entry)) {
                return false;
            }
            Map.Entry<?, ?> other = (Map.Entry<?, ?>) o;
            return Objects.equals(SINGLE_QUEUE_ID, other.getKey()) && Objects.equals(value, other.getValue());
        }

        @Override
        public int hashCode() {
            return Integer.hashCode(SINGLE_QUEUE_ID) ^ Objects.hashCode(value);
        }

        @Override
        public String toString() {
            return SINGLE_QUEUE_ID + "=" + value;
        }
    }
}
