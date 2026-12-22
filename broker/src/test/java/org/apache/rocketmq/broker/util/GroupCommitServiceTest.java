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
import java.util.concurrent.TimeUnit;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class GroupCommitServiceTest {
    @Test(timeout = 10000)
    public void drainsAcceptedRequestsInOrderAndRecoversAfterFailedBatch() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        List<List<Integer>> batches = new ArrayList<>();
        GroupCommitService<Integer> service = new GroupCommitService<>("TestGroupCommit", 2, batch -> {
            batches.add(new ArrayList<>(batch));
            if (batch.contains(1)) {
                entered.countDown();
                release.join();
            }
            if (batch.contains(2)) {
                throw new IllegalStateException("write failed");
            }
        });
        assertThat(service.submit(0).isCompletedExceptionally()).isTrue();
        service.start();
        try {
            CompletableFuture<Void> first = service.submit(1);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> second = service.submit(2);
            CompletableFuture<Void> third = service.submit(3);
            CompletableFuture<Void> last = service.submit(4);
            assertThat(first.isDone()).isFalse();
            assertThat(last.isDone()).isFalse();

            CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::shutdown);
            while (!service.isStopped()) {
                Thread.sleep(1);
            }
            assertThat(service.submit(5).isCompletedExceptionally()).isTrue();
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
