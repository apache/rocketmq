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

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import org.apache.rocketmq.common.ServiceThread;

/**
 * One writer drains the requests already available, without waiting to fill a batch.
 * The commit function consumes the ordered list synchronously and must not retain it.
 */
public class GroupCommitService<T> extends ServiceThread {
    private final LinkedBlockingQueue<Request<T>> queue = new LinkedBlockingQueue<>();
    private final String name;
    private final int batchSize;
    private final Consumer<List<T>> commit;

    public GroupCommitService(String name, int batchSize, Consumer<List<T>> commit) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        this.name = name;
        this.batchSize = batchSize;
        this.commit = commit;
        this.stopped = true;
    }

    @Override
    public String getServiceName() {
        return name;
    }

    public CompletableFuture<Void> submit(T value) {
        Request<T> request = new Request<>(value);
        if (!isStopped()) {
            queue.add(request);
            // Shutdown may have drained the queue between the check and the enqueue.
            if (!isStopped() || !queue.remove(request)) {
                wakeup();
                return request.future;
            }
        }
        request.future.completeExceptionally(new RejectedExecutionException(name + " is not running"));
        return request.future;
    }

    @Override
    public void run() {
        List<Request<T>> requests = new ArrayList<>(batchSize);
        List<T> values = new ArrayList<>(batchSize);
        while (!isStopped() || !queue.isEmpty()) {
            if (queue.drainTo(requests, batchSize) == 0) {
                waitForRunning(1000);
                continue;
            }
            for (Request<T> request : requests) {
                values.add(request.value);
            }
            try {
                commit.accept(values);
                requests.forEach(request -> request.future.complete(null));
            } catch (Exception e) {
                log.error("{} failed to commit {} requests", name, requests.size(), e);
                requests.forEach(request -> request.future.completeExceptionally(e));
            }
            values.clear();
            requests.clear();
        }
    }

    @Override
    public void shutdown(boolean interrupt) {
        super.shutdown(interrupt);
        // ServiceThread's timed join may return early. Do not close storage during a commit.
        if (thread != null && thread.isAlive()) {
            Uninterruptibles.joinUninterruptibly(thread);
        }
    }

    private static class Request<T> {
        private final T value;
        private final CompletableFuture<Void> future = new CompletableFuture<>();

        Request(T value) {
            this.value = value;
        }
    }
}
