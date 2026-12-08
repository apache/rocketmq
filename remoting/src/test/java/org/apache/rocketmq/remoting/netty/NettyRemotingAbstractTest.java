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
package org.apache.rocketmq.remoting.netty;

import com.google.common.base.Stopwatch;
import io.netty.channel.Channel;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.Meter;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.remoting.InvokeCallback;
import org.apache.rocketmq.remoting.common.SemaphoreReleaseOnlyOnce;
import org.apache.rocketmq.remoting.metrics.RemotingMetricsManager;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Spy;
import org.mockito.junit.MockitoJUnitRunner;

import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.HISTOGRAM_RPC_LATENCY;
import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.LABEL_IS_LONG_POLLING;
import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.LABEL_PROTOCOL_TYPE;
import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.LABEL_REQUEST_CODE;
import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.LABEL_RESPONSE_CODE;
import static org.apache.rocketmq.remoting.metrics.RemotingMetricsConstant.LABEL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class NettyRemotingAbstractTest {
    @Spy
    private NettyRemotingAbstract remotingAbstract = new NettyRemotingClient(new NettyClientConfig());

    @Test
    public void testHistogramEnabledWhileWriteIsPending() {
        Channel channel = mock(Channel.class);
        DefaultChannelPromise write = new DefaultChannelPromise(channel, ImmediateEventExecutor.INSTANCE);
        RemotingMetricsManager manager = new RemotingMetricsManager();
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, null);
        request.setProcessTimer(Stopwatch.createStarted());
        request.setSuspended(true);
        RemotingCommand response = RemotingCommand.createResponseCommand(ResponseCode.SUCCESS, null);
        when(channel.writeAndFlush(response)).thenReturn(write);

        NettyRemotingAbstract.writeResponse(channel, request, response, null, manager);
        request.setCode(RequestCode.PULL_MESSAGE);
        request.setSuspended(false);
        response.setCode(ResponseCode.SYSTEM_ERROR);
        LongHistogram histogram = mock(LongHistogram.class);
        manager.initMetrics(meterFor(histogram), () -> Attributes.builder().put("late", true));
        write.setSuccess();

        verify(histogram).record(anyLong(), eq(Attributes.builder()
            .put(LABEL_IS_LONG_POLLING, true).put(LABEL_REQUEST_CODE, "send_message")
            .put(LABEL_RESPONSE_CODE, "success").put(LABEL_RESULT, "success").build()));
    }

    @Test
    public void testCustomLabelsAreCapturedBeforeWriteAndUseCurrentRecorder() {
        Channel channel = mock(Channel.class);
        DefaultChannelPromise write = new DefaultChannelPromise(channel, ImmediateEventExecutor.INSTANCE);
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, null);
        request.setProcessTimer(Stopwatch.createStarted());
        RemotingCommand response = RemotingCommand.createResponseCommand(ResponseCode.SUCCESS, null);
        when(channel.writeAndFlush(response)).thenReturn(write);
        AtomicInteger context = new AtomicInteger(17);
        RemotingMetricsManager original = new RemotingMetricsManager();
        original.setAttributesBuilderSupplier(() -> Attributes.builder().put("context", context.get()));
        remotingAbstract.setRemotingMetricsManager(original);
        AtomicInteger callbacks = new AtomicInteger();
        remotingAbstract.writeResponse(channel, request, response, ignored -> callbacks.incrementAndGet());

        context.set(42);
        LongHistogram histogram = mock(LongHistogram.class);
        RemotingMetricsManager replacement = new RemotingMetricsManager();
        replacement.initMetrics(meterFor(histogram), null);
        remotingAbstract.setRemotingMetricsManager(replacement);
        write.cancel(false);
        verify(histogram).record(anyLong(), eq(Attributes.builder().put("context", 17)
            .put(LABEL_PROTOCOL_TYPE, "remoting").put(LABEL_IS_LONG_POLLING, false)
            .put(LABEL_REQUEST_CODE, "send_message").put(LABEL_RESPONSE_CODE, "success")
            .put(LABEL_RESULT, "cancelled").build()));
        assertThat(callbacks.get()).isEqualTo(1);
    }

    @Test
    public void testOneWayAndFailedWriteRecordTheirResult() {
        Channel channel = mock(Channel.class);
        RemotingMetricsManager manager = new RemotingMetricsManager();
        LongHistogram histogram = mock(LongHistogram.class);
        manager.initMetrics(meterFor(histogram), null);
        RemotingCommand response = RemotingCommand.createResponseCommand(ResponseCode.SUCCESS, null);
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, null);
        request.setProcessTimer(Stopwatch.createStarted());
        when(channel.writeAndFlush(response)).thenThrow(new IllegalStateException("write failed"));
        NettyRemotingAbstract.writeResponse(channel, request, response, null, manager);
        request.markOnewayRPC();
        NettyRemotingAbstract.writeResponse(channel, request, response, null, manager);
        verify(channel).writeAndFlush(response);
        for (String result : new String[] {"oneway", "write_channel_failed"}) {
            verify(histogram).record(anyLong(), eq(Attributes.builder()
                .put(LABEL_IS_LONG_POLLING, false).put(LABEL_REQUEST_CODE, "send_message")
                .put(LABEL_RESPONSE_CODE, "success").put(LABEL_RESULT, result).build()));
        }
    }

    private Meter meterFor(LongHistogram histogram) {
        Meter meter = mock(Meter.class, RETURNS_DEEP_STUBS);
        when(meter.histogramBuilder(HISTOGRAM_RPC_LATENCY).setDescription("Rpc latency")
            .setUnit("milliseconds").ofLongs().build()).thenReturn(histogram);
        return meter;
    }

    @Test
    public void testProcessResponseCommand() throws InterruptedException {
        final Semaphore semaphore = new Semaphore(0);
        ResponseFuture responseFuture = new ResponseFuture(null, 1, 3000, new InvokeCallback() {
            @Override
            public void operationComplete(ResponseFuture responseFuture) {

            }

            @Override
            public void operationSucceed(RemotingCommand response) {
                assertThat(semaphore.availablePermits()).isEqualTo(0);
            }

            @Override
            public void operationFail(Throwable throwable) {

            }
        }, new SemaphoreReleaseOnlyOnce(semaphore));

        remotingAbstract.responseTable.putIfAbsent(1, responseFuture);

        RemotingCommand response = RemotingCommand.createResponseCommand(0, "Foo");
        response.setOpaque(1);
        remotingAbstract.processResponseCommand(null, response);

        // Acquire the release permit after call back
        semaphore.acquire(1);
        assertThat(semaphore.availablePermits()).isEqualTo(0);
    }

    @Test
    public void testProcessResponseCommand_NullCallBack() throws InterruptedException {
        final Semaphore semaphore = new Semaphore(0);
        ResponseFuture responseFuture = new ResponseFuture(null, 1, 3000, null,
            new SemaphoreReleaseOnlyOnce(semaphore));

        remotingAbstract.responseTable.putIfAbsent(1, responseFuture);

        RemotingCommand response = RemotingCommand.createResponseCommand(0, "Foo");
        response.setOpaque(1);
        remotingAbstract.processResponseCommand(null, response);

        assertThat(semaphore.availablePermits()).isEqualTo(1);
    }

    @Test
    public void testProcessResponseCommand_RunCallBackInCurrentThread() throws InterruptedException {
        final Semaphore semaphore = new Semaphore(0);
        ResponseFuture responseFuture = new ResponseFuture(null, 1, 3000, new InvokeCallback() {
            @Override
            public void operationComplete(ResponseFuture responseFuture) {

            }

            @Override
            public void operationSucceed(RemotingCommand response) {
                assertThat(semaphore.availablePermits()).isEqualTo(0);
            }

            @Override
            public void operationFail(Throwable throwable) {

            }
        }, new SemaphoreReleaseOnlyOnce(semaphore));

        remotingAbstract.responseTable.putIfAbsent(1, responseFuture);
        when(remotingAbstract.getCallbackExecutor()).thenReturn(null);

        RemotingCommand response = RemotingCommand.createResponseCommand(0, "Foo");
        response.setOpaque(1);
        remotingAbstract.processResponseCommand(null, response);

        // Acquire the release permit after call back finished in current thread
        semaphore.acquire(1);
        assertThat(semaphore.availablePermits()).isEqualTo(0);
    }

    @Test
    public void testScanResponseTable() {
        int dummyId = 1;
        // mock timeout
        ResponseFuture responseFuture = new ResponseFuture(null, dummyId, -1000, new InvokeCallback() {
            @Override
            public void operationComplete(ResponseFuture responseFuture) {

            }

            @Override
            public void operationSucceed(RemotingCommand response) {

            }

            @Override
            public void operationFail(Throwable throwable) {

            }
        }, null);
        remotingAbstract.responseTable.putIfAbsent(dummyId, responseFuture);
        remotingAbstract.scanResponseTable();
        assertNull(remotingAbstract.responseTable.get(dummyId));
    }

    @Test
    public void testProcessRequestCommand() throws InterruptedException {
        final Semaphore semaphore = new Semaphore(0);
        RemotingCommand request = RemotingCommand.createRequestCommand(1, null);
        ResponseFuture responseFuture = new ResponseFuture(null, 1, request, 3000,
            new InvokeCallback() {
                @Override
                public void operationComplete(ResponseFuture responseFuture) {

                }

                @Override
                public void operationSucceed(RemotingCommand response) {
                    assertThat(semaphore.availablePermits()).isEqualTo(0);
                }

                @Override
                public void operationFail(Throwable throwable) {

                }
            }, new SemaphoreReleaseOnlyOnce(semaphore));

        remotingAbstract.responseTable.putIfAbsent(1, responseFuture);
        RemotingCommand response = RemotingCommand.createResponseCommand(0, "Foo");
        response.setOpaque(1);
        remotingAbstract.processResponseCommand(null, response);

        // Acquire the release permit after call back
        semaphore.acquire(1);
        assertThat(semaphore.availablePermits()).isEqualTo(0);
    }
}