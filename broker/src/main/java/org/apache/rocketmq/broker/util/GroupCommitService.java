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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.ThreadFactoryImpl;
import org.apache.rocketmq.common.utils.ThreadUtils;

/**
 * One writer drains the requests already available, without waiting to fill a batch.
 * The commit function consumes the ordered list synchronously and must not retain it.
 */
public class GroupCommitService<T> extends ServiceThread {
    private final ArrayBlockingQueue<Request<T>> queue;
    private final String name;
    private final int batchSize;
    private final Consumer<List<T>> commit;
    private final int callbackThreads;
    private final int callbackCapacity;
    private final Semaphore callbackSlots;

    public GroupCommitService(String name, int capacity, int batchSize, int callbackThreads, Consumer<List<T>> commit) {
        if (batchSize <= 0 || callbackThreads <= 0) {
            throw new IllegalArgumentException("batchSize and callbackThreads must be positive");
        }
        this.callbackThreads = callbackThreads;
        // Allow one batch in progress in addition to a full write queue.
        this.callbackCapacity = Math.addExact(capacity, batchSize);
        this.callbackSlots = new Semaphore(callbackCapacity);
        // Give waiting maintenance producers a turn even under sustained request traffic.
        this.queue = new ArrayBlockingQueue<>(capacity, true);
        this.name = name;
        this.batchSize = batchSize;
        this.commit = commit;
        this.stopped = true;
    }

    @Override
    public String getServiceName() {
        return name;
    }

    /**
     * Fail fast on admission. Once accepted, only the returned future reports commit failures.
     */
    public CompletableFuture<Void> submit(T value) {
        return enqueue(value, false);
    }

    /** Mandatory writes wait for space as well as for persistence. */
    public void submitAndWait(T value) {
        enqueue(value, true).join();
    }

    private CompletableFuture<Void> enqueue(T value, boolean waitForSpace) {
        if (isStopped()) {
            throw new RejectedExecutionException(name + " is not running");
        }
        // Reserve completion capacity before accepting the write. A durable request
        // must never be rejected by the callback pool or run callbacks on the writer.
        if (!waitForSpace && !callbackSlots.tryAcquire()) {
            throw new RejectedExecutionException(name + " callbacks are full");
        }
        Request<T> request = new Request<>(value, !waitForSpace);
        try {
            if (waitForSpace) {
                Uninterruptibles.putUninterruptibly(queue, request);
            } else if (!queue.offer(request)) {
                throw new RejectedExecutionException(name + " queue is full");
            }
            // Shutdown can drain the queue while a producer is waiting for a slot.
            if (isStopped() && queue.remove(request)) {
                throw new RejectedExecutionException(name + " is stopping");
            }
        } catch (RuntimeException e) {
            if (request.async) {
                callbackSlots.release();
            }
            throw e;
        }
        wakeup();
        return request.future;
    }

    @Override
    public void run() {
        ExecutorService callbacks = ThreadUtils.newThreadPoolExecutor(callbackThreads, callbackThreads, 0L,
            TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(callbackCapacity), new ThreadFactoryImpl(name + "Callback_"));
        try {
            drain(callbacks);
        } finally {
            callbacks.shutdown();
            Uninterruptibles.awaitTerminationUninterruptibly(callbacks);
        }
    }

    private void drain(ExecutorService callbacks) {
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
            Exception failure = null;
            try {
                commit.accept(values);
            } catch (Exception e) {
                log.error("{} failed to commit {} requests", name, requests.size(), e);
                failure = e;
            }
            for (Request<T> request : requests) {
                complete(request, failure, callbacks);
            }
            values.clear();
            requests.clear();
        }
    }

    private void complete(Request<T> request, Exception failure, ExecutorService callbacks) {
        if (!request.async) {
            // This future is private to submitAndWait. No user callback can run here.
            request.complete(failure);
            return;
        }
        callbacks.execute(() -> {
            try {
                request.complete(failure);
            } finally {
                callbackSlots.release();
            }
        });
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
        private final boolean async;
        private final CompletableFuture<Void> future = new CompletableFuture<>();

        Request(T value, boolean async) {
            this.value = value;
            this.async = async;
        }

        void complete(Exception failure) {
            if (failure == null) {
                future.complete(null);
            } else {
                future.completeExceptionally(failure);
            }
        }
    }
}
