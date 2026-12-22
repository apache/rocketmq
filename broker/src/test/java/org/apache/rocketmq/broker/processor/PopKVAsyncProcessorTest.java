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
package org.apache.rocketmq.broker.processor;

import io.netty.channel.ChannelHandlerContext;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.pop.PopConsumerRecord;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.body.BatchAck;
import org.apache.rocketmq.remoting.protocol.body.BatchAckMessageRequestBody;
import org.apache.rocketmq.remoting.protocol.header.AckMessageRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.ChangeInvisibleTimeRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.ExtraInfoUtil;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

public class PopKVAsyncProcessorTest {
    private BrokerController broker;
    private ChannelHandlerContext context;

    @Before
    public void setup() throws Exception {
        broker = Mockito.mock(BrokerController.class, Mockito.RETURNS_DEEP_STUBS);
        BrokerConfig config = new BrokerConfig();
        config.setPopConsumerKVServiceEnable(true);
        config.setAppendAckAsync(false);
        config.setAppendCkAsync(false);
        Mockito.when(broker.getBrokerConfig()).thenReturn(config);
        Mockito.when(broker.getTopicConfigManager().selectTopicConfig("topic")).thenReturn(new TopicConfig("topic"));
        Mockito.when(broker.getMessageStore().getMinOffsetInQueue(anyString(), anyInt())).thenReturn(0L);
        Mockito.when(broker.getMessageStore().getMaxOffsetInQueue(anyString(), anyInt())).thenReturn(100L);
        Mockito.when(broker.getBrokerMetricsManager().getRemotingMetricsManager()).thenReturn(null);
        context = Mockito.mock(ChannelHandlerContext.class, Mockito.RETURNS_DEEP_STUBS);
    }

    private void verifyResponse(RemotingCommand request, int code) {
        ArgumentCaptor<RemotingCommand> response = ArgumentCaptor.forClass(RemotingCommand.class);
        Mockito.verify(context.channel()).writeAndFlush(response.capture());
        Assert.assertEquals(code, response.getValue().getCode());
        Assert.assertEquals(request.getOpaque(), response.getValue().getOpaque());
    }

    private RemotingCommand ackRequest() {
        AckMessageRequestHeader header = new AckMessageRequestHeader();
        header.setTopic("topic");
        header.setConsumerGroup("group");
        header.setQueueId(0);
        header.setOffset(1L);
        header.setExtraInfo(ExtraInfoUtil.buildExtraInfo(0, 10, 30000, 0, "topic", "broker", 0) + " 1");
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.ACK_MESSAGE, header);
        request.makeCustomHeaderToNet();
        return request;
    }

    @Test(timeout = 10000)
    public void ackWaitsForPersistence() throws Exception {
        CompletableFuture<Boolean> persisted = new CompletableFuture<>();
        Mockito.when(broker.getPopConsumerService().ackAsync(anyList()))
            .thenReturn(persisted);
        RemotingCommand request = ackRequest();
        Assert.assertNull(new AckMessageProcessor(broker).processRequestAsync(context, request));
        Mockito.verify(context.channel(), Mockito.never()).writeAndFlush(Mockito.any());
        persisted.complete(true);
        verifyResponse(request, ResponseCode.SUCCESS);
    }

    @Test(timeout = 10000)
    public void ackReportsPersistenceFailure() throws Exception {
        CompletableFuture<Boolean> persisted = new CompletableFuture<>();
        Mockito.when(broker.getPopConsumerService().ackAsync(anyList()))
            .thenReturn(persisted);
        RemotingCommand request = ackRequest();
        Assert.assertNull(new AckMessageProcessor(broker).processRequestAsync(context, request));
        persisted.completeExceptionally(new IllegalStateException("disk failed"));
        verifyResponse(request, ResponseCode.SYSTEM_ERROR);
    }

    private BatchAck bitmap(int queueId, int reviveId) {
        BatchAck ack = new BatchAck();
        ack.setConsumerGroup("group");
        ack.setTopic("topic");
        ack.setRetry("0");
        ack.setQueueId(queueId);
        ack.setReviveQueueId(reviveId);
        ack.setStartOffset(1);
        ack.setPopTime(10);
        ack.setInvisibleTime(30000);
        BitSet bits = new BitSet();
        bits.set(0, 2);
        ack.setBitSet(bits);
        return ack;
    }

    private RemotingCommand batchRequest(BatchAck... acks) {
        BatchAckMessageRequestBody body = new BatchAckMessageRequestBody();
        body.setBrokerName("broker");
        body.setAcks(Arrays.asList(acks));
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.BATCH_ACK_MESSAGE, null);
        request.setBody(body.encode());
        return request;
    }

    @Test(timeout = 10000)
    public void batchAckSubmitsAllBitmapsOnceAndWaitsForTheWrite() throws Exception {
        CompletableFuture<Boolean> persisted = new CompletableFuture<>();
        Mockito.when(broker.getPopConsumerService().ackAsync(anyList())).thenReturn(persisted);
        RemotingCommand request = batchRequest(bitmap(0, 0), bitmap(1, 0));
        Assert.assertNull(new AckMessageProcessor(broker).processRequestAsync(context, request));
        Mockito.verify(broker.getPopConsumerService()).ackAsync(Mockito.argThat((List<PopConsumerRecord> records) ->
            records.size() == 4 && records.get(0).getQueueId() == 0 && records.get(1).getOffset() == 2
                && records.get(2).getQueueId() == 1 && records.get(3).getOffset() == 2));
        Mockito.verify(context.channel(), Mockito.never()).writeAndFlush(Mockito.any());
        persisted.completeExceptionally(new IllegalStateException("disk failed"));
        verifyResponse(request, ResponseCode.SYSTEM_ERROR);
    }

    @Test(timeout = 10000)
    public void rejectedAckAndMixedBatchReturnBusyWithoutAdvancingOffsets() throws Exception {
        Mockito.when(broker.getPopConsumerService().ackAsync(anyList()))
            .thenThrow(new RejectedExecutionException("queue full"));
        AckMessageProcessor processor = new AckMessageProcessor(broker);
        RemotingCommand request = batchRequest(bitmap(0, KeyBuilder.POP_ORDER_REVIVE_QUEUE), bitmap(1, 0), bitmap(2, 0));
        Assert.assertEquals(ResponseCode.SYSTEM_BUSY, processor.processRequestAsync(context, request).getCode());
        Assert.assertEquals(ResponseCode.SYSTEM_BUSY, processor.processRequestAsync(context, ackRequest()).getCode());
        Mockito.verify(broker.getPopConsumerService(), Mockito.times(2)).ackAsync(anyList());
        Mockito.verify(broker.getConsumerOffsetManager(), Mockito.never()).queryOffset("group", "topic", 0);
        Mockito.verify(broker.getConsumerOffsetManager(), Mockito.never())
            .commitOffset(anyString(), anyString(), anyString(), anyInt(), anyLong());
        Mockito.verify(broker.getBrokerStatsManager(), Mockito.never()).incBrokerAckNums(anyInt());
        Mockito.verify(context.channel(), Mockito.never()).writeAndFlush(Mockito.any());
    }

    @Test(timeout = 10000)
    public void directCallerReceivesAResponseAndOneWayRequestsDoNotWriteBack() throws Exception {
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        Mockito.when(broker.getPopConsumerService().ackAsync(anyList()))
            .thenReturn(CompletableFuture.completedFuture(true), pending);
        AckMessageProcessor processor = new AckMessageProcessor(broker);
        Assert.assertEquals(ResponseCode.SUCCESS, processor.processRequest(context, ackRequest()).getCode());
        RemotingCommand oneWay = ackRequest();
        oneWay.markOnewayRPC();
        Assert.assertNull(processor.processRequestAsync(context, oneWay));
        pending.complete(true);
        Mockito.verify(context.channel(), Mockito.never()).writeAndFlush(Mockito.any());
    }

    private RemotingCommand changeRequest() {
        ChangeInvisibleTimeRequestHeader header = new ChangeInvisibleTimeRequestHeader();
        header.setTopic("topic");
        header.setConsumerGroup("group");
        header.setQueueId(0);
        header.setOffset(1L);
        header.setInvisibleTime(60000L);
        header.setExtraInfo(ExtraInfoUtil.buildExtraInfo(0, 10, 30000, 0, "topic", "broker", 0) + " 1");
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.CHANGE_MESSAGE_INVISIBLETIME, header);
        request.makeCustomHeaderToNet();
        return request;
    }

    @Test(timeout = 10000)
    public void rejectedChangeReturnsBusy() throws Exception {
        Mockito.when(broker.getPopConsumerService().changeInvisibilityDuration(anyLong(), anyLong(), anyLong(),
            anyLong(), anyString(), anyString(), anyInt(), anyLong(), anyBoolean()))
            .thenThrow(new RejectedExecutionException("queue full"));
        RemotingCommand request = changeRequest();
        Assert.assertNull(new ChangeInvisibleTimeProcessor(broker).processRequest(context, request));
        verifyResponse(request, ResponseCode.SYSTEM_BUSY);
    }

    private void change(boolean fail) throws Exception {
        CompletableFuture<Void> persisted = new CompletableFuture<>();
        Mockito.when(broker.getPopConsumerService().changeInvisibilityDuration(anyLong(), anyLong(), anyLong(),
            anyLong(), anyString(), anyString(), anyInt(), anyLong(), anyBoolean())).thenReturn(persisted);
        ChangeInvisibleTimeProcessor processor = new ChangeInvisibleTimeProcessor(broker);
        RemotingCommand request = changeRequest();
        Assert.assertNull(processor.processRequest(context, request));
        Mockito.verify(context.channel(), Mockito.never()).writeAndFlush(Mockito.any());
        if (fail) {
            persisted.completeExceptionally(new IllegalStateException("disk failed"));
        } else {
            persisted.complete(null);
        }
        verifyResponse(request, fail ? ResponseCode.SYSTEM_ERROR : ResponseCode.SUCCESS);
    }

    @Test(timeout = 10000)
    public void changeIsAsyncEvenWithLegacyAsyncFlagsDisabled() throws Exception {
        change(false);
    }

    @Test(timeout = 10000)
    public void changeReportsPersistenceFailure() throws Exception {
        change(true);
    }
}
