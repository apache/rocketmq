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
package org.apache.rocketmq.broker.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class GroupCommitServiceTest {
    @Test(timeout = 10000)
    public void preparationReleasesUnusedCapacityAndShutdownDrainsReservedWrites() throws Exception {
        List<Integer> committed = new ArrayList<>();
        GroupCommitService<Integer> service = new GroupCommitService<>("TestWriter", 1, 1, 1, committed::addAll);
        CompletableFuture<Void> preparing = new CompletableFuture<>();
        CompletableFuture<Integer> release = new CompletableFuture<>();
        service.start();
        try {
            for (int i = 0; i < 3; i++) {
                assertThat(service.submitPrepared(() -> null).isDone()).isTrue();
                assertThatThrownBy(() -> service.submitPrepared(() -> {
                    throw new IllegalStateException("prepare failed");
                })).isInstanceOf(IllegalStateException.class);
            }
            CompletableFuture<Void> accepted = CompletableFuture.supplyAsync(() -> service.submitPrepared(() -> {
                preparing.complete(null);
                return release.join();
            })).thenCompose(future -> future);
            preparing.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> service.submitPrepared(() -> {
                throw new AssertionError("rejected requests must not prepare");
            })).isInstanceOf(RejectedExecutionException.class);
            CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::shutdown);
            while (!service.isStopped()) {
                Thread.sleep(1);
            }
            release.complete(7);
            stopped.get(5, TimeUnit.SECONDS);
            accepted.get(5, TimeUnit.SECONDS);
            assertThat(committed).containsExactly(7);
        } finally {
            release.complete(7);
            service.shutdown();
        }
    }

    @Test(timeout = 10000)
    public void slowCallbacksDoNotBlockWritesOrGetDroppedAtShutdown() throws Exception {
        CompletableFuture<Void> startWriting = new CompletableFuture<>();
        CompletableFuture<String> callbackThread = new CompletableFuture<>();
        CompletableFuture<Void> releaseCallback = new CompletableFuture<>();
        GroupCommitService<Integer> service = new GroupCommitService<>("TestWriter", 1, 1, 1, batch -> {
            startWriting.join();
            if (batch.contains(2)) {
                throw new IllegalStateException("disk failed");
            }
        });
        service.start();
        try {
            CompletableFuture<Void> first = service.submit(1).thenRun(() -> {
                callbackThread.complete(Thread.currentThread().getName());
                releaseCallback.join();
            });
            startWriting.complete(null);
            assertThat(callbackThread.get(5, TimeUnit.SECONDS)).startsWith("TestWriterCallback_");
            CompletableFuture<String> failed = service.submit(2).handle((unused, error) -> {
                assertThat(error).isInstanceOf(IllegalStateException.class);
                return Thread.currentThread().getName();
            });
            // The writer is free even though both callback slots are occupied.
            CompletableFuture.runAsync(() -> service.submitAndWait(3)).get(5, TimeUnit.SECONDS);
            assertThat(failed.isDone()).isFalse();
            assertThatThrownBy(() -> service.submitPrepared(() -> {
                throw new AssertionError("full callbacks must reject before preparation");
            })).isInstanceOf(RejectedExecutionException.class)
                .hasMessageContaining("callbacks");
            CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::shutdown);
            while (!service.isStopped()) {
                Thread.sleep(1);
            }
            assertThat(stopped.isDone()).isFalse();
            releaseCallback.complete(null);
            stopped.get(5, TimeUnit.SECONDS);
            assertThat(first.isDone()).isTrue();
            assertThat(failed.get(5, TimeUnit.SECONDS)).startsWith("TestWriterCallback_");
        } finally {
            startWriting.complete(null);
            releaseCallback.complete(null);
            service.shutdown();
        }
    }

    @Test(timeout = 10000)
    public void drainsAcceptedRequestsInOrderAndRecoversAfterFailedBatch() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        List<List<Integer>> batches = new ArrayList<>();
        GroupCommitService<Integer> service = new GroupCommitService<>("TestGroupCommit", 3, 2, 2, batch -> {
            batches.add(new ArrayList<>(batch));
            if (batch.contains(1)) {
                entered.countDown();
                release.join();
            }
            if (batch.contains(2)) {
                throw new IllegalStateException("write failed");
            }
        });
        assertThatThrownBy(() -> service.submit(0)).isInstanceOf(RejectedExecutionException.class);
        service.start();
        try {
            CompletableFuture<Void> first = service.submit(1);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> second = service.submit(2);
            CompletableFuture<Void> third = service.submit(3);
            CompletableFuture<Void> last = service.submit(4);
            assertThatThrownBy(() -> service.submit(5)).isInstanceOf(RejectedExecutionException.class);
            assertThat(first.isDone()).isFalse();
            assertThat(last.isDone()).isFalse();

            CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::shutdown);
            while (!service.isStopped()) {
                Thread.sleep(1);
            }
            assertThatThrownBy(() -> service.submit(5)).isInstanceOf(RejectedExecutionException.class);
            assertThat(stopped.isDone()).isFalse();
            release.complete(null);
            stopped.get(5, TimeUnit.SECONDS);

            assertThat(first.isCompletedExceptionally()).isFalse();
            assertThat(first.isDone()).isTrue();
            assertThat(second.isCompletedExceptionally()).isTrue();
            assertThat(third.isCompletedExceptionally()).isTrue();
            assertThat(last.isDone()).isTrue();
            assertThat(last.isCompletedExceptionally()).isFalse();
            assertThat(batches).containsExactly(Collections.singletonList(1), Arrays.asList(2, 3), Collections.singletonList(4));
        } finally {
            release.complete(null);
            service.shutdown();
        }
    }
}
