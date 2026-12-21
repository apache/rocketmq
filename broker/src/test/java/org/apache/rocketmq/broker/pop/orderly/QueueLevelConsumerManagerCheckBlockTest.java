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
package org.apache.rocketmq.broker.pop.orderly;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class QueueLevelConsumerManagerCheckBlockTest {

    private static final String TOPIC = "%LMQ%$T#parent#0001$sthr_abc";
    private static final String GROUP = "G#group";

    @Test
    public void missReturnsFalseWithoutCreatingContainer() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        assertThat(manager.checkBlock("attempt-1", TOPIC, GROUP, 0, 60_000)).isFalse();
        assertThat(manager.getTable()).isEmpty();
        assertThat(manager.getOrderInfoCount()).isZero();
        assertThat(manager.checkBlock(null, TOPIC, GROUP, 0, 60_000)).isFalse();
        assertThat(manager.getTable()).isEmpty();
    }

    @Test
    public void existingLeaseBehaviorUnchanged() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        manager.update("attempt-1", false, TOPIC, GROUP, 0, popTime, 60_000, Collections.singletonList(0L), new StringBuilder());
        assertThat(manager.getTable()).hasSize(1);
        // Same attemptId within invisible window: not blocked for the holder.
        assertThat(manager.checkBlock("attempt-1", TOPIC, GROUP, 0, 60_000)).isFalse();
        // Different attemptId while lease is invisible: blocked.
        assertThat(manager.checkBlock("attempt-2", TOPIC, GROUP, 0, 60_000)).isTrue();
        // Missing queueId inside an existing container: false, no new entry.
        assertThat(manager.checkBlock("attempt-2", TOPIC, GROUP, 1, 60_000)).isFalse();
        assertThat(manager.getTable().get(TOPIC + "@" + GROUP)).hasSize(1);
    }

    @Test
    public void clearBlockAndRemoveOnMissingKeyAreSafe() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        manager.clearBlock(TOPIC, GROUP, 0);
        manager.remove(TOPIC, GROUP);
        assertThat(manager.getTable()).isEmpty();
        manager.update("attempt-1", false, TOPIC, GROUP, 0, System.currentTimeMillis(), 60_000, Collections.singletonList(0L), new StringBuilder());
        manager.clearBlock(TOPIC, GROUP, 0);
        assertThat(manager.checkBlock("attempt-2", TOPIC, GROUP, 0, 60_000)).isFalse();
        manager.remove(TOPIC, GROUP);
        assertThat(manager.getTable()).isEmpty();
    }

    @Test
    public void updateStillMergesRedeliveryCountAfterAtomicChange() {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        long popTime = System.currentTimeMillis();
        manager.update("attempt-" + popTime, false, TOPIC, GROUP, 0, popTime, 60_000,
            Collections.singletonList(5L), new StringBuilder());
        manager.update("attempt-" + (popTime + 1), false, TOPIC, GROUP, 0, popTime + 1, 60_000,
            Collections.singletonList(5L), new StringBuilder());
        assertThat(manager.getTable().get(TOPIC + "@" + GROUP).get(0).getOffsetConsumedCount())
            .containsEntry(5L, 1);
        // Same attemptId re-entry keeps the previous count map semantics.
        manager.update("attempt-" + (popTime + 1), false, TOPIC, GROUP, 0, popTime + 2, 60_000,
            Collections.singletonList(5L), new StringBuilder());
        assertThat(manager.getTable().get(TOPIC + "@" + GROUP).get(0).getOffsetConsumedCount())
            .containsEntry(5L, 1);
    }

    @Test
    public void concurrentCheckAndUpdateNeverLoseLease() throws Exception {
        QueueLevelConsumerManager manager = new QueueLevelConsumerManager();
        int threads = 8;
        int perThread = 2000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger blocked = new AtomicInteger();
        long basePopTime = System.currentTimeMillis();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        if (id == 0) {
                            manager.update("attempt-" + i, false, TOPIC, GROUP, 0, basePopTime + i, 60_000,
                                Collections.singletonList(0L), new StringBuilder());
                        } else {
                            if (manager.checkBlock("other-" + id, TOPIC, GROUP, 0, 60_000)) {
                                blocked.incrementAndGet();
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertThat(done.await(60, TimeUnit.SECONDS)).isTrue();
        pool.shutdownNow();
        // The writer's lease must survive all concurrent pure queries.
        assertThat(manager.getTable()).hasSize(1);
        assertThat(manager.getTable().get(TOPIC + "@" + GROUP)).hasSize(1);
        assertThat(manager.checkBlock("other-x", TOPIC, GROUP, 0, 60_000)).isTrue();
    }
}