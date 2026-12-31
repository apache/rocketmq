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

import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.consumer.store.OffsetStore;
import org.apache.rocketmq.client.stat.ConsumerStatsManager;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.junit.Assume;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class OrderlyConsumeWatchdogTest {
    private final MessageQueue mq = new MessageQueue("orders", "broker-a", 3);
    private final BlockingQueue<String> warnings = new LinkedBlockingQueue<>();

    @Test
    public void reportsWaiterAndDroppedOwnerWhileBothWorkersAreOccupied() throws Exception {
        verifyQueueContention(null);
    }

    @Test
    public void reportsContentionWithVirtualWaiter() throws Exception {
        ExecutorService executor;
        try {
            executor = (ExecutorService) Executors.class.getMethod("newVirtualThreadPerTaskExecutor").invoke(null);
        } catch (NoSuchMethodException e) {
            Assume.assumeNoException("Requires JDK 21 or later", e);
            return;
        }
        try {
            verifyQueueContention(executor);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private DefaultMQPushConsumerImpl createConsumer() {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("group");
        consumer.setConsumeThreadMin(2);
        consumer.setConsumeThreadMax(2);
        DefaultMQPushConsumerImpl impl = mock(DefaultMQPushConsumerImpl.class);
        when(impl.getDefaultMQPushConsumer()).thenReturn(consumer);
        when(impl.messageModel()).thenReturn(MessageModel.CLUSTERING);
        when(impl.getRebalanceImpl()).thenReturn(mock(RebalanceImpl.class));
        when(impl.getConsumerStatsManager()).thenReturn(mock(ConsumerStatsManager.class));

        return impl;
    }

    private void verifyQueueContention(ExecutorService executor) throws Exception {
        DefaultMQPushConsumerImpl impl = createConsumer();
        // On JDK 21, an owner pinned in synchronized can occupy the only virtual thread carrier.
        boolean platformOwner = executor != null
            && (Integer.getInteger("jdk.virtualThreadScheduler.parallelism", Runtime.getRuntime().availableProcessors()) == 1
            || Integer.getInteger("jdk.virtualThreadScheduler.maxPoolSize", Integer.MAX_VALUE) == 1);
        if (!platformOwner) {
            impl.getDefaultMQPushConsumer().setConsumeExecutor(executor);
        }
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch resumed = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        MessageListenerOrderly listener = (messages, context) -> {
            context.setAutoCommit(false);
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            } else {
                resumed.countDown();
            }
            return ConsumeOrderlyStatus.SUCCESS;
        };

        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 50, warnings::add);
        ConsumeMessageOrderlyService service = new ConsumeMessageOrderlyService(impl, listener, watchdog);
        ProcessQueue oldQueue = new ProcessQueue();
        ProcessQueue newQueue = new ProcessQueue();
        service.start();
        try {
            submit(service, oldQueue);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            // Simulate reassignment while the old callback still owns the local queue monitor.
            oldQueue.setDropped(true);
            if (platformOwner) {
                enqueue(newQueue);
                executor.submit(service.new ConsumeRequest(newQueue, mq));
            } else {
                submit(service, newQueue);
            }

            String first = warnings.poll(5, TimeUnit.SECONDS);
            String second = warnings.poll(5, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            assertThat(second).isNotNull();
            String waiter = first.contains("WAITING_LOCK") ? first : second;
            String owner = first.contains("CONSUMING") ? first : second;
            assertThat(waiter).contains("phase=WAITING_LOCK", "group=group", "mq=" + mq,
                "processQueue=" + System.identityHashCode(newQueue), "dropped=false", "state=BLOCKED",
                "ownerProcessQueue=" + System.identityHashCode(oldQueue), "ownerDropped=true",
                "ownerState=WAITING", "CountDownLatch.await");
            assertThat(owner).contains("phase=CONSUMING", "processQueue=" + System.identityHashCode(oldQueue),
                "CountDownLatch.await");
            assertThat(warnings.poll(200, TimeUnit.MILLISECONDS)).isNull();
            assertThat(calls.get()).isEqualTo(1);
            release.countDown();
            assertThat(resumed.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            release.countDown();
            service.shutdown(5000);
        }
        assertThat(watchdog.watch(mq, newQueue, new Object())).isNull();
    }

    private void submit(ConsumeMessageOrderlyService service, ProcessQueue pq) {
        MessageExt message = enqueue(pq);
        service.submitConsumeRequest(Collections.singletonList(message), pq, mq, true);
    }

    private MessageExt enqueue(ProcessQueue pq) {
        pq.setLocked(true);
        MessageExt message = new MessageExt();
        message.setTopic(mq.getTopic());
        message.setBody(new byte[] {1});
        assertThat(pq.putMessage(Collections.singletonList(message))).isTrue();
        return message;
    }

    @Test
    public void doesNotCountExceptionFormattingAsListenerTime() throws Exception {
        CountDownLatch formatting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch retried = new CountDownLatch(1);
        RuntimeException failure = new RuntimeException() {
            @Override
            public String getMessage() {
                formatting.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "listener failed";
            }
        };
        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 50, warnings::add);
        ConsumeMessageOrderlyService service = new ConsumeMessageOrderlyService(createConsumer(), (messages, context) -> {
            if (formatting.getCount() != 0) {
                context.setSuspendCurrentQueueTimeMillis(10);
                throw failure;
            }
            context.setAutoCommit(false);
            retried.countDown();
            return ConsumeOrderlyStatus.SUCCESS;
        }, watchdog);
        ProcessQueue pq = new ProcessQueue();
        service.start();
        try {
            submit(service, pq);
            assertThat(formatting.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(warnings.poll(250, TimeUnit.MILLISECONDS)).isNull();
            release.countDown();
            assertThat(retried.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            release.countDown();
            service.shutdown(5000);
        }
    }

    @Test
    public void inlineTaskDoesNotReplaceOuterTaskOnSameThread() throws Exception {
        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 50, warnings::add);
        watchdog.start();
        try (OrderlyConsumeWatchdog.Task outer = watchdog.watch(mq, new ProcessQueue(), new Object())) {
            outer.acquired();
            outer.enterListener();
            try (OrderlyConsumeWatchdog.Task inner = watchdog.watch(new MessageQueue("other", "broker-a", 0),
                new ProcessQueue(), new Object())) {
                inner.acquired();
            }
            assertThat(warnings.poll(5, TimeUnit.SECONDS)).contains("phase=CONSUMING", "mq=" + mq);
            outer.exitListener();
        } finally {
            watchdog.shutdown();
        }
    }

    @Test
    public void schedulesOnlyAfterFirstRequestAndCannotRestartOnLateDispatch() {
        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 50, warnings::add);
        watchdog.start();
        try {
            assertThat(watchdog.isScheduled()).isFalse();
            try (OrderlyConsumeWatchdog.Task task = watchdog.watch(mq, new ProcessQueue(), new Object())) {
                task.acquired();
                assertThat(watchdog.isScheduled()).isTrue();
            }
        } finally {
            watchdog.shutdown();
        }
        assertThat(watchdog.watch(mq, new ProcessQueue(), new Object())).isNull();
        assertThat(watchdog.isScheduled()).isFalse();
    }

    @Test
    public void continuesConsumingWhenWatchdogThreadCreationFails() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        // Fail the first child thread created by the consumption worker, without exhausting JVM threads.
        InheritableThreadLocal<Boolean> failOnce = new InheritableThreadLocal<Boolean>() {
            @Override
            protected Boolean childValue(Boolean parentValue) {
                if (attempts.incrementAndGet() == 1) {
                    throw new OutOfMemoryError("unable to create new native thread");
                }
                return parentValue;
            }
        };
        ExecutorService worker = Executors.newSingleThreadExecutor();
        DefaultMQPushConsumerImpl impl = createConsumer();
        impl.getDefaultMQPushConsumer().setConsumeExecutor(worker);
        when(impl.getOffsetStore()).thenReturn(mock(OffsetStore.class));
        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 1000, warnings::add);
        BlockingQueue<Long> consumed = new LinkedBlockingQueue<>();
        ConsumeMessageOrderlyService service = new ConsumeMessageOrderlyService(impl, (messages, context) -> {
            consumed.add(messages.get(0).getQueueOffset());
            return ConsumeOrderlyStatus.SUCCESS;
        }, watchdog);
        ProcessQueue pq = new ProcessQueue();
        pq.setLocked(true);
        try {
            service.start();
            worker.submit(() -> failOnce.set(true)).get(5, TimeUnit.SECONDS);
            for (long offset = 0; offset < 3; offset++) {
                MessageExt message = new MessageExt();
                message.setTopic(mq.getTopic());
                message.setQueueOffset(offset);
                message.setBody(new byte[] {1});
                boolean dispatch = pq.putMessage(Collections.singletonList(message));
                service.submitConsumeRequest(Collections.singletonList(message), pq, mq, dispatch);
                // Wait for the previous request to drain before testing the next dispatch.
                worker.submit(() -> { }).get(5, TimeUnit.SECONDS);
            }
            assertThat(attempts.get()).isEqualTo(1);
            assertThat(consumed).containsExactly(0L, 1L, 2L);
            assertThat(watchdog.isScheduled()).isFalse();
        } finally {
            service.shutdown(5000);
            worker.shutdownNow();
            worker.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void disabledWatchdogDoesNotTrackTasks() {
        OrderlyConsumeWatchdog watchdog = new OrderlyConsumeWatchdog("group", 0, warnings::add);
        watchdog.start();
        try {
            assertThat(watchdog.watch(mq, new ProcessQueue(), new Object())).isNull();
        } finally {
            watchdog.shutdown();
        }
    }

    @Test
    public void monitorsEachInvocationAfterAnotherServiceShutsDown() throws Exception {
        OrderlyConsumeWatchdog first = new OrderlyConsumeWatchdog("first", 30, warnings::add);
        OrderlyConsumeWatchdog second = new OrderlyConsumeWatchdog("second", 30, warnings::add);
        first.start();
        second.start();
        try (OrderlyConsumeWatchdog.Task other = first.watch(mq, new ProcessQueue(), new Object());
            OrderlyConsumeWatchdog.Task task = second.watch(mq, new ProcessQueue(), new Object())) {
            other.acquired();
            first.shutdown();
            first.shutdown();
            task.acquired();
            task.enterListener();
            task.exitListener();
            assertThat(warnings.poll(120, TimeUnit.MILLISECONDS)).isNull();
            for (int i = 0; i < 2; i++) {
                task.enterListener();
                assertThat(warnings.poll(5, TimeUnit.SECONDS)).contains("phase=CONSUMING", "group=second");
                task.exitListener();
            }
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }
}
