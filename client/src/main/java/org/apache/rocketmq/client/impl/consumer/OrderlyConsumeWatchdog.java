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
package org.apache.rocketmq.client.impl.consumer;

import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.rocketmq.common.ThreadFactoryImpl;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;

/**
 * Observe orderly workers independently of the consume pool and the broker lock renewal thread.
 * Only inspect JVM stacks for overdue tasks. Never acquire the queue monitor from the watchdog.
 */
class OrderlyConsumeWatchdog {
    private static final Logger log = LoggerFactory.getLogger(OrderlyConsumeWatchdog.class);
    private static final int STACK_DEPTH = 20;
    // Guarded by OrderlyConsumeWatchdog.class. Do not retain a scheduler after the last consumer stops.
    private static ScheduledThreadPoolExecutor scheduler;
    private static int users;

    private final String group;
    private final long timeoutMillis;
    private final Consumer<String> warn;
    private final Set<Task> tasks = ConcurrentHashMap.newKeySet();
    private volatile boolean enabled;
    private volatile ScheduledFuture<?> future;

    OrderlyConsumeWatchdog(String group) {
        this(group, Long.getLong("rocketmq.client.orderlyConsumeWatchdogTimeoutMillis", 60000L), log::warn);
    }

    OrderlyConsumeWatchdog(String group, long timeoutMillis, Consumer<String> warn) {
        this.group = group;
        this.timeoutMillis = timeoutMillis;
        this.warn = warn;
    }

    void start() {
        enabled = timeoutMillis > 0;
    }

    // A consumer can fail to start after its consume service has started. Do not retain an
    // idle service on the shared scheduler before the first request actually runs.
    private void schedule() {
        synchronized (OrderlyConsumeWatchdog.class) {
            if (!enabled || future != null) {
                return;
            }
            try {
                if (scheduler == null) {
                    scheduler = new ScheduledThreadPoolExecutor(1, new ThreadFactoryImpl("OrderlyConsumeWatchdog_", true));
                    scheduler.setRemoveOnCancelPolicy(true);
                }
                long interval = Math.min(5000L, timeoutMillis);
                future = scheduler.scheduleWithFixedDelay(this::scan, interval, interval, TimeUnit.MILLISECONDS);
                users++;
            } catch (RuntimeException | LinkageError | OutOfMemoryError e) {
                enabled = false;
                stopSchedulerIfIdle();
                log.warn("Unable to start orderly consumption watchdog, group={}", group, e);
            }
        }
    }

    void shutdown() {
        synchronized (OrderlyConsumeWatchdog.class) {
            enabled = false;
            if (future != null) {
                future.cancel(false);
                future = null;
                users--;
                stopSchedulerIfIdle();
            }
        }
        tasks.clear();
    }

    private static void stopSchedulerIfIdle() {
        if (users == 0 && scheduler != null) {
            scheduler.shutdown();
            scheduler = null;
        }
    }

    boolean isScheduled() {
        return future != null;
    }

    Task watch(MessageQueue mq, ProcessQueue pq, Object monitor) {
        if (!enabled) {
            return null;
        }
        if (!isScheduled()) {
            schedule();
        }
        Task task = new Task(mq, pq, monitor);
        tasks.add(task);
        // Shutdown may have cleared the set between the first check and registration.
        if (!isScheduled()) {
            task.close();
            return null;
        }
        return task;
    }

    private void scan() {
        long now = System.nanoTime();
        Map<Object, Task> owners = null;
        for (Task task : tasks) {
            try {
                // Task ownership is published only inside synchronized, including on virtual threads.
                if (task.waiting && owners == null) {
                    owners = new IdentityHashMap<>();
                    for (Task candidate : tasks) {
                        if (!candidate.waiting) {
                            owners.put(candidate.monitor, candidate);
                        }
                    }
                }
                task.check(now, owners);
            } catch (RuntimeException | LinkageError e) {
                log.warn("Failed to inspect orderly consumption, group={}", group, e);
            }
        }
    }

    final class Task implements AutoCloseable {
        private final MessageQueue mq;
        private final ProcessQueue pq;
        private final Object monitor;
        private final Thread thread = Thread.currentThread();
        private final long waitStart = System.nanoTime();
        private volatile boolean waiting = true;
        private volatile long listenerStart;
        // Accessed only by the watchdog. A single request may invoke the listener many times.
        private long reportedStart;

        Task(MessageQueue mq, ProcessQueue pq, Object monitor) {
            this.mq = mq;
            this.pq = pq;
            this.monitor = monitor;
        }

        void acquired() {
            waiting = false;
        }

        void enterListener() {
            listenerStart = System.nanoTime();
        }

        void exitListener() {
            listenerStart = 0;
        }

        @Override
        public void close() {
            tasks.remove(this);
        }

        private void check(long now, Map<Object, Task> owners) {
            boolean waitingForLock = waiting;
            long start = waitingForLock ? waitStart : listenerStart;
            long elapsed = TimeUnit.NANOSECONDS.toMillis(now - start);
            if (start == 0 || start == reportedStart || elapsed < timeoutMillis) {
                return;
            }

            String details;
            Thread.State state = thread.getState();
            if (waitingForLock) {
                if (state != Thread.State.BLOCKED || owners == null) {
                    return;
                }
                Task owner = owners.get(monitor);
                if (owner == null || !tasks.contains(owner)) {
                    return;
                }
                details = "owner=" + owner.thread.getName() + ", ownerId=" + owner.thread.getId()
                    + ", ownerProcessQueue=" + System.identityHashCode(owner.pq) + ", ownerDropped=" + owner.pq.isDropped()
                    + ", ownerState=" + owner.thread.getState() + ", ownerStack=" + owner.stack();
                if (!waiting || !tasks.contains(owner)) {
                    return;
                }
            } else {
                details = "stack=" + stack();
                if (listenerStart != start) {
                    return;
                }
            }
            if (tasks.contains(this)) {
                reportedStart = start;
                warn.accept("Slow orderly consumption, phase=" + (waitingForLock ? "WAITING_LOCK" : "CONSUMING")
                    + ", group=" + group + ", mq=" + mq + ", processQueue=" + System.identityHashCode(pq)
                    + ", dropped=" + pq.isDropped() + ", thread=" + thread.getName() + ", threadId=" + thread.getId()
                    + ", state=" + state + ", elapsedMillis=" + elapsed + ", " + details);
            }
        }

        private String stack() {
            StackTraceElement[] trace = thread.getStackTrace();
            return Arrays.toString(trace.length > STACK_DEPTH ? Arrays.copyOf(trace, STACK_DEPTH) : trace);
        }
    }
}
