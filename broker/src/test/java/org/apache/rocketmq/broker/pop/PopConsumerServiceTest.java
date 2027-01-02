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
package org.apache.rocketmq.broker.pop;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.failover.EscapeBridge;
import org.apache.rocketmq.broker.longpolling.PopLongPollingService;
import org.apache.rocketmq.broker.offset.ConsumerOffsetManager;
import org.apache.rocketmq.broker.pop.orderly.ConsumerOrderInfoManager;
import org.apache.rocketmq.broker.processor.PopMessageProcessor;
import org.apache.rocketmq.broker.subscription.SubscriptionGroupManager;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.KeyBuilder;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.ConsumeInitMode;
import org.apache.rocketmq.common.constant.PermName;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.store.AppendMessageResult;
import org.apache.rocketmq.store.AppendMessageStatus;
import org.apache.rocketmq.store.GetMessageResult;
import org.apache.rocketmq.store.GetMessageStatus;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.PutMessageResult;
import org.apache.rocketmq.store.PutMessageStatus;
import org.apache.rocketmq.store.SelectMappedBufferResult;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.exception.ConsumeQueueException;
import org.apache.rocketmq.store.stats.BrokerStatsManager;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

public class PopConsumerServiceTest {

    private final String clientHost = "127.0.0.1:8888";
    private final String groupId = "groupId";
    private final String topicId = "topicId";
    private final int queueId = 2;
    private final String attemptId = UUID.randomUUID().toString().toUpperCase();
    private final String filePath = PopConsumerRocksdbStoreTest.getRandomStorePath();

    private BrokerController brokerController;
    private PopConsumerService consumerService;

    @Before
    public void init() throws IOException {
        BrokerConfig brokerConfig = new BrokerConfig();
        brokerConfig.setEnablePopLog(true);
        brokerConfig.setEnablePopBufferMerge(true);
        brokerConfig.setEnablePopMessageThreshold(true);
        brokerConfig.setPopInflightMessageThreshold(100);
        brokerConfig.setPopConsumerKVServiceLog(true);
        brokerConfig.setEnableRetryTopicV2(true);
        MessageStoreConfig messageStoreConfig = new MessageStoreConfig();
        messageStoreConfig.setStorePathRootDir(filePath);

        TopicConfigManager topicConfigManager = Mockito.mock(TopicConfigManager.class);
        SubscriptionGroupManager subscriptionGroupManager = Mockito.mock(SubscriptionGroupManager.class);
        ConsumerOffsetManager consumerOffsetManager = Mockito.mock(ConsumerOffsetManager.class);
        PopMessageProcessor popMessageProcessor = Mockito.mock(PopMessageProcessor.class);
        PopLongPollingService popLongPollingService = Mockito.mock(PopLongPollingService.class);
        ConsumerOrderInfoManager consumerOrderInfoManager = Mockito.mock(ConsumerOrderInfoManager.class);

        brokerController = Mockito.mock(BrokerController.class);
        Mockito.when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        Mockito.when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);
        Mockito.when(brokerController.getSubscriptionGroupManager()).thenReturn(subscriptionGroupManager);
        Mockito.when(brokerController.getMessageStoreConfig()).thenReturn(messageStoreConfig);
        Mockito.when(brokerController.getConsumerOffsetManager()).thenReturn(consumerOffsetManager);
        Mockito.when(brokerController.getPopMessageProcessor()).thenReturn(popMessageProcessor);
        Mockito.when(popMessageProcessor.getPopLongPollingService()).thenReturn(popLongPollingService);
        Mockito.when(brokerController.getConsumerOrderInfoManager()).thenReturn(consumerOrderInfoManager);

        consumerService = new PopConsumerService(brokerController);
    }

    @After
    public void shutdown() throws IOException {
        FileUtils.deleteDirectory(new File(filePath));
    }

    public PopConsumerRecord getConsumerTestRecord() {
        PopConsumerRecord popConsumerRecord = new PopConsumerRecord();
        popConsumerRecord.setPopTime(System.currentTimeMillis());
        popConsumerRecord.setGroupId(groupId);
        popConsumerRecord.setTopicId(topicId);
        popConsumerRecord.setQueueId(queueId);
        popConsumerRecord.setRetryFlag(PopConsumerRecord.RetryType.NORMAL_TOPIC.getCode());
        popConsumerRecord.setAttemptTimes(0);
        popConsumerRecord.setInvisibleTime(TimeUnit.SECONDS.toMillis(20));
        popConsumerRecord.setAttemptId(UUID.randomUUID().toString().toUpperCase());
        return popConsumerRecord;
    }

    @Test
    public void reviveAfterEnablingBufferWithoutCacheTest() throws IllegalAccessException {
        BrokerConfig brokerConfig = brokerController.getBrokerConfig();
        brokerConfig.setEnablePopBufferMerge(false);
        consumerService = new PopConsumerService(brokerController);
        Assert.assertNull(FieldUtils.readField(consumerService, "popConsumerCache", true));
        consumerService.getPopConsumerStore().start();
        try {
            Assert.assertEquals(0, consumerService.revive(new AtomicLong(), 1));
            brokerConfig.setEnablePopBufferMerge(true);
            Assert.assertEquals(0, consumerService.revive(new AtomicLong(), 1));
        } finally {
            consumerService.shutdown();
        }
    }

    @Test
    public void isPopShouldStopTest() throws IllegalAccessException {
        Assert.assertFalse(consumerService.isPopShouldStop(groupId, topicId, queueId));
        PopConsumerCache consumerCache = (PopConsumerCache) FieldUtils.readField(
            consumerService, "popConsumerCache", true);
        for (int i = 0; i < 100; i++) {
            PopConsumerRecord record = getConsumerTestRecord();
            record.setOffset(i);
            consumerCache.writeRecords(Collections.singletonList(record));
        }
        Assert.assertTrue(consumerService.isPopShouldStop(groupId, topicId, queueId));
    }

    @Test
    public void pendingFilterCountTest() throws ConsumeQueueException {
        MessageStore messageStore = Mockito.mock(MessageStore.class);
        Mockito.when(messageStore.getMaxOffsetInQueue(topicId, queueId)).thenReturn(100L);
        Mockito.when(brokerController.getMessageStore()).thenReturn(messageStore);
        ConsumerOffsetManager consumerOffsetManager = brokerController.getConsumerOffsetManager();
        Mockito.when(consumerOffsetManager.queryOffset(groupId, topicId, queueId)).thenReturn(20L);
        Assert.assertEquals(consumerService.getPendingFilterCount(groupId, topicId, queueId), 80L);
    }

    private MessageExt getMessageExt() {
        MessageExt messageExt = new MessageExt();
        messageExt.setTopic(topicId);
        messageExt.setQueueId(queueId);
        messageExt.setBody(new byte[128]);
        messageExt.setBornHost(new InetSocketAddress("127.0.0.1", 8080));
        messageExt.setStoreHost(new InetSocketAddress("127.0.0.1", 8080));
        messageExt.putUserProperty("Key", "Value");
        return messageExt;
    }

    @Test
    public void recodeRetryMessageTest() throws Exception {
        GetMessageResult getMessageResult = new GetMessageResult();
        getMessageResult.setStatus(GetMessageStatus.FOUND);

        // result is empty
        SelectMappedBufferResult bufferResult = new SelectMappedBufferResult(
            0, ByteBuffer.allocate(10), 10, null);
        getMessageResult.addMessage(bufferResult);
        getMessageResult.getMessageMapedList().clear();
        GetMessageResult result = consumerService.recodeRetryMessage(
            getMessageResult, topicId, 0, 100, 200);
        Assert.assertEquals(0, result.getMessageMapedList().size());

        ByteBuffer buffer = ByteBuffer.wrap(
            MessageDecoder.encode(getMessageExt(), false));
        getMessageResult = new GetMessageResult();
        getMessageResult.setStatus(GetMessageStatus.FOUND);
        getMessageResult.addMessage(new SelectMappedBufferResult(
            0, buffer, buffer.remaining(), null));
        result = consumerService.recodeRetryMessage(
            getMessageResult, topicId, 0, 100, 200);
        Assert.assertNotNull(result);
        Assert.assertEquals(1, result.getMessageMapedList().size());
    }

    @Test
    public void addGetMessageResultTest() {
        PopConsumerContext context = new PopConsumerContext(
            clientHost, System.currentTimeMillis(), 20000, groupId, false, ConsumeInitMode.MIN, attemptId);
        GetMessageResult result = new GetMessageResult();
        result.setStatus(GetMessageStatus.FOUND);
        result.getMessageQueueOffset().add(100L);
        consumerService.handleGetMessageResult(
            context, result, topicId, queueId, PopConsumerRecord.RetryType.NORMAL_TOPIC, 100);
        Assert.assertEquals(1, context.getGetMessageResultList().size());
    }

    @Test
    public void getMessageAsyncTest() throws Exception {
        MessageStore messageStore = Mockito.mock(MessageStore.class);
        Mockito.when(brokerController.getMessageStore()).thenReturn(messageStore);
        Mockito.when(messageStore.getMessageAsync(groupId, topicId, queueId, 0, 10, null))
            .thenReturn(CompletableFuture.completedFuture(null));
        GetMessageResult getMessageResult = consumerService.getMessageAsync(
            "127.0.0.1:8888", groupId, topicId, queueId, 0, 10, null).join();
        Assert.assertNull(getMessageResult);

        // success when first get message
        GetMessageResult firstGetMessageResult = new GetMessageResult();
        firstGetMessageResult.setStatus(GetMessageStatus.FOUND);
        Mockito.when(messageStore.getMessageAsync(groupId, topicId, queueId, 0, 10, null))
            .thenReturn(CompletableFuture.completedFuture(firstGetMessageResult));
        getMessageResult = consumerService.getMessageAsync(
            "127.0.0.1:8888", groupId, topicId, queueId, 0, 10, null).join();
        Assert.assertEquals(GetMessageStatus.FOUND, getMessageResult.getStatus());

        // reset offset from server
        firstGetMessageResult.setStatus(GetMessageStatus.OFFSET_FOUND_NULL);
        firstGetMessageResult.setNextBeginOffset(25);
        GetMessageResult resetGetMessageResult = new GetMessageResult();
        resetGetMessageResult.setStatus(GetMessageStatus.FOUND);
        Mockito.when(messageStore.getMessageAsync(groupId, topicId, queueId, 25, 10, null))
            .thenReturn(CompletableFuture.completedFuture(resetGetMessageResult));
        getMessageResult = consumerService.getMessageAsync(
            "127.0.0.1:8888", groupId, topicId, queueId, 0, 10, null).join();
        Assert.assertEquals(GetMessageStatus.FOUND, getMessageResult.getStatus());

        // fifo block
        PopConsumerContext context = new PopConsumerContext(
            clientHost, System.currentTimeMillis(), 20000, groupId, false, ConsumeInitMode.MIN, attemptId);
        consumerService.setFifoBlocked(context, groupId, topicId, queueId, Collections.singletonList(100L), resetGetMessageResult);
        Mockito.when(brokerController.getConsumerOrderInfoManager()
            .checkBlock(anyString(), anyString(), anyString(), anyInt(), anyLong())).thenReturn(true);
        Assert.assertTrue(consumerService.isFifoBlocked(context, groupId, topicId, queueId));

        // get message async normal
        CompletableFuture<PopConsumerContext> future = CompletableFuture.completedFuture(context);
        Assert.assertEquals(0L, consumerService.getMessageAsync(future, clientHost, groupId, topicId, queueId,
            10, null, PopConsumerRecord.RetryType.NORMAL_TOPIC).join().getRestCount());

        // get message result full, no need get again
        for (int i = 0; i < 10; i++) {
            ByteBuffer buffer = ByteBuffer.wrap(MessageDecoder.encode(getMessageExt(), false));
            getMessageResult.addMessage(new SelectMappedBufferResult(
                0, buffer, buffer.remaining(), null), i);
        }
        context.addGetMessageResult(getMessageResult, topicId, queueId, PopConsumerRecord.RetryType.NORMAL_TOPIC, 0);

        Mockito.when(brokerController.getMessageStore().getMaxOffsetInQueue(topicId, queueId)).thenReturn(100L);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, queueId)).thenReturn(0L);
        Assert.assertEquals(100L, consumerService.getMessageAsync(future, clientHost, groupId, topicId, queueId,
            10, null, PopConsumerRecord.RetryType.NORMAL_TOPIC).join().getRestCount());

        // fifo block test
        context = new PopConsumerContext(
            clientHost, System.currentTimeMillis(), 20000, groupId, true, ConsumeInitMode.MIN, attemptId);
        future = CompletableFuture.completedFuture(context);
        Assert.assertEquals(0L, consumerService.getMessageAsync(future, clientHost, groupId, topicId, queueId,
            10, null, PopConsumerRecord.RetryType.NORMAL_TOPIC).join().getRestCount());
    }

    @Test
    public void getMessageFromTopicAsyncQueueRotationTest() {
        long count = (long) Integer.MAX_VALUE + 1;
        assertQueueOrder(count, true, 1, 0);
        assertQueueOrder(count + 1, true, 0, 1);
        assertQueueOrder(Integer.MAX_VALUE, false, 1, 2, 0);
        assertQueueOrder(1L << 32, true, 0, 2, 1);
        assertQueueOrder(Long.MAX_VALUE - 2, false, 2, 0, 1);
    }

    @Test
    public void getMessageFromTopicAsyncInitialOrderTest() {
        assertQueueOrder(0L, true, 2, 1, 0);
        assertQueueOrder(0L, false, 0, 1, 2);
        assertQueueOrder(0L, false);
    }

    private void assertQueueOrder(long requestCount, boolean priorityOrderAsc, Integer... expected) {
        brokerController.getBrokerConfig().setPriorityOrderAsc(priorityOrderAsc);
        TopicConfig config = new TopicConfig(topicId);
        config.setReadQueueNums(expected.length);
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(config);

        PopConsumerService service = Mockito.spy(consumerService);
        CompletableFuture<PopConsumerContext> future = CompletableFuture.completedFuture(null);
        Mockito.doReturn(future).when(service).getMessageAsync(
            any(), anyString(), anyString(), anyString(), anyInt(), anyInt(), any(), any());
        service.getMessageFromTopicAsync(future, clientHost, groupId, topicId, requestCount, 10, null,
            PopConsumerRecord.RetryType.NORMAL_TOPIC).join();

        ArgumentCaptor<Integer> queues = ArgumentCaptor.forClass(Integer.class);
        Mockito.verify(service, Mockito.times(expected.length)).getMessageAsync(
            any(), anyString(), anyString(), anyString(), queues.capture(), anyInt(), any(), any());
        Assert.assertEquals(Arrays.asList(expected), queues.getAllValues());
    }

    @Test
    public void popAsyncTest() {
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        TopicConfigManager topicConfigManager = Mockito.mock(TopicConfigManager.class);
        Mockito.when(topicConfigManager.selectTopicConfig(topicId)).thenReturn(new TopicConfig(
            topicId, 2, 2, PermName.PERM_READ | PermName.PERM_WRITE, 0));
        Mockito.when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);

        String[] retryTopic = new String[] {
            KeyBuilder.buildPopRetryTopicV1(topicId, groupId),
            KeyBuilder.buildPopRetryTopicV2(topicId, groupId)
        };

        for (String retry : retryTopic) {
            GetMessageResult getMessageResult = new GetMessageResult();
            getMessageResult.setStatus(GetMessageStatus.NO_MATCHED_MESSAGE);
            getMessageResult.setMinOffset(0L);
            getMessageResult.setMaxOffset(1L);
            getMessageResult.setNextBeginOffset(1L);
            Mockito.doReturn(CompletableFuture.completedFuture(getMessageResult))
                .when(consumerServiceSpy).getMessageAsync(clientHost, groupId, retry, 0, 0, 10, null);
            Mockito.doReturn(CompletableFuture.completedFuture(getMessageResult))
                .when(consumerServiceSpy).getMessageAsync(clientHost, groupId, retry, 0, 0, 8, null);
        }

        for (int i = -1; i < 2; i++) {
            GetMessageResult getMessageResult = new GetMessageResult();
            getMessageResult.setStatus(GetMessageStatus.FOUND);
            getMessageResult.setMinOffset(0L);
            getMessageResult.setMaxOffset(1L);
            getMessageResult.setNextBeginOffset(1L);
            getMessageResult.addMessage(Mockito.mock(SelectMappedBufferResult.class), 1L);

            Mockito.doReturn(CompletableFuture.completedFuture(getMessageResult))
                .when(consumerServiceSpy).getMessageAsync(clientHost, groupId, topicId, i, 0, 8, null);
            Mockito.doReturn(CompletableFuture.completedFuture(getMessageResult))
                .when(consumerServiceSpy).getMessageAsync(clientHost, groupId, topicId, i, 0, 9, null);
            Mockito.doReturn(CompletableFuture.completedFuture(getMessageResult))
                .when(consumerServiceSpy).getMessageAsync(clientHost, groupId, topicId, i, 0, 10, null);
        }

        // pop broker
        consumerServiceSpy.popAsync(clientHost, System.currentTimeMillis(),
            20000, groupId, topicId, -1, 10, false, attemptId, ConsumeInitMode.MIN, null, null).join();
    }

    @Test
    public void ackAsyncTest() {
        long current = System.currentTimeMillis();
        consumerService.getPopConsumerStore().start();
        consumerService.ackAsync(
            current, 10, groupId, topicId, queueId, 100).join();
        consumerService.changeInvisibilityDuration(current, 10,
            current + 100, 10, groupId, topicId, queueId, 100, false);
        consumerService.shutdown();
    }

    @Test
    public void reviveSkipIfGroupAbsent() {
        String groupName = "PopGroupAbsent";
        brokerController.getBrokerConfig().setPopReviveSkipIfGroupAbsent(true);
        PopConsumerRecord record = Mockito.mock(PopConsumerRecord.class);
        Mockito.when(record.getGroupId()).thenReturn(groupName);
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(groupName)).thenReturn(false);
        CompletableFuture<Boolean> result = consumerService.revive(record);
        Assert.assertTrue(result.join());
    }

    @Test
    public void reviveRetryTest() {
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(null);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, 0)).thenReturn(-1L);

        consumerService.createRetryTopicIfNeeded(groupId, topicId);
        consumerService.clearCache(groupId, topicId, queueId);
        MessageExt messageExt = new MessageExt();
        messageExt.setBody("body".getBytes());
        messageExt.setBornTimestamp(System.currentTimeMillis());
        messageExt.setFlag(0);
        messageExt.setSysFlag(0);
        messageExt.setReconsumeTimes(1);
        messageExt.putUserProperty("key", "value");

        PopConsumerRecord record = new PopConsumerRecord();
        record.setTopicId("topic");
        record.setGroupId("group");
        Mockito.when(brokerController.getBrokerStatsManager()).thenReturn(Mockito.mock(BrokerStatsManager.class));
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getEscapeBridge().putMessageToSpecificQueue(any(MessageExtBrokerInner.class)))
            .thenReturn(new PutMessageResult(
                PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));

        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        Mockito.doNothing().when(consumerServiceSpy).createRetryTopicIfNeeded(any(), any());
        Assert.assertTrue(consumerServiceSpy.reviveRetry(record, messageExt));

        // write message error
        Mockito.when(brokerController.getEscapeBridge().putMessageToSpecificQueue(any(MessageExtBrokerInner.class)))
            .thenReturn(new PutMessageResult(PutMessageStatus.UNKNOWN_ERROR,
                new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR)));
        Assert.assertFalse(consumerServiceSpy.reviveRetry(record, messageExt));

        // revive backoff
        consumerService.getPopConsumerStore().start();
        List<PopConsumerRecord> consumerRecordList = IntStream.range(0, 3)
            .mapToObj(i -> {
                PopConsumerRecord temp = new PopConsumerRecord();
                temp.setPopTime(0);
                temp.setInvisibleTime(20 * 1000);
                temp.setTopicId("topic");
                temp.setGroupId("group");
                temp.setQueueId(2);
                temp.setOffset(i);
                return temp;
            })
            .collect(Collectors.toList());
        consumerService.getPopConsumerStore().writeRecords(consumerRecordList);

        Mockito.doReturn(CompletableFuture.completedFuture(null))
            .when(consumerServiceSpy).getMessageAsync(any(PopConsumerRecord.class));
        consumerServiceSpy.revive(new AtomicLong(20 * 1000), 1);

        Mockito.doReturn(CompletableFuture.completedFuture(
                Triple.of(null, "GetMessageResult is null", false)))
            .when(consumerServiceSpy).getMessageAsync(any(PopConsumerRecord.class));
        consumerServiceSpy.revive(new AtomicLong(20 * 1000), 1);

        Mockito.doReturn(CompletableFuture.completedFuture(
                Triple.of(Mockito.mock(MessageExt.class), null, false)))
            .when(consumerServiceSpy).getMessageAsync(any(PopConsumerRecord.class));
        consumerServiceSpy.revive(new AtomicLong(20 * 1000), 1);
        consumerService.shutdown();
    }

    @Test
    public void reviveBackoffRetryTest() {
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(anyString())).thenReturn(true);
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);

        consumerService.getPopConsumerStore().start();

        long popTime = 1000000000L;
        long invisibleTime = 60 * 1000L;
        PopConsumerRecord record = new PopConsumerRecord();
        record.setPopTime(popTime);
        record.setInvisibleTime(invisibleTime);
        record.setTopicId("topic");
        record.setGroupId("group");
        record.setQueueId(0);
        record.setOffset(0);
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(record));

        Mockito.doReturn(CompletableFuture.completedFuture(Triple.of(Mockito.mock(MessageExt.class), "", false)))
            .when(consumerServiceSpy).getMessageAsync(any(PopConsumerRecord.class));
        Mockito.when(brokerController.getEscapeBridge().putMessageToSpecificQueue(any(MessageExtBrokerInner.class))).thenReturn(
            new PutMessageResult(PutMessageStatus.UNKNOWN_ERROR, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))
        );

        long visibleTimestamp = popTime + invisibleTime;

        // revive fails
        Assert.assertEquals(1, consumerServiceSpy.revive(new AtomicLong(visibleTimestamp), 1));
        // should be invisible now
        Assert.assertEquals(0, consumerService.getPopConsumerStore().scanExpiredRecords(0, visibleTimestamp, 1).size());
        // will be visible again in 10 seconds
        Assert.assertEquals(1, consumerService.getPopConsumerStore().scanExpiredRecords(visibleTimestamp, System.currentTimeMillis() + visibleTimestamp + 10 * 1000, 1).size());

        consumerService.shutdown();
    }

    @Test
    public void transferToFsStoreTest() {
        Assert.assertNotNull(consumerService.getServiceName());
        brokerController.getBrokerConfig().setReviveQueueNum(5);
        Map<Long, Integer> expectedQueues = new LinkedHashMap<>();
        expectedQueues.put(0L, 0);
        expectedQueues.put((long) Integer.MAX_VALUE, 2);
        expectedQueues.put(1L << 31, 3);
        expectedQueues.put((1L << 31) + 1, 4);
        expectedQueues.put(1L << 32, 1);
        expectedQueues.put(Long.MAX_VALUE, 2);

        List<PopConsumerRecord> consumerRecordList = expectedQueues.keySet().stream()
            .map(offset -> {
                PopConsumerRecord temp = new PopConsumerRecord();
                temp.setPopTime(0);
                temp.setInvisibleTime(20 * 1000);
                temp.setTopicId("topic");
                temp.setGroupId("group");
                temp.setQueueId(2);
                temp.setOffset(offset);
                return temp;
            })
            .collect(Collectors.toList());

        Mockito.when(brokerController.getPopMessageProcessor().buildCkMsg(any(), anyInt()))
            .thenReturn(new MessageExtBrokerInner());
        Mockito.when(brokerController.getMessageStore()).thenReturn(Mockito.mock(MessageStore.class));
        Mockito.when(brokerController.getMessageStore().asyncPutMessage(any()))
            .thenReturn(CompletableFuture.completedFuture(
                new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK))));

        consumerService.getPopConsumerStore().start();
        try {
            consumerService.getPopConsumerStore().writeRecords(consumerRecordList);
            consumerService.transferToFsStore();
        } finally {
            consumerService.getPopConsumerStore().shutdown();
        }

        expectedQueues.forEach((offset, reviveQueueId) ->
            Mockito.verify(brokerController.getPopMessageProcessor()).buildCkMsg(
                Mockito.argThat(ck -> ck.getStartOffset() == offset), Mockito.eq(reviveQueueId)));
    }

    @Test
    public void testChangeInvisibilityDurationWithSuspendTrue() {
        long current = System.currentTimeMillis();
        long popTime = current - 1000;
        long invisibleTime = 10000;
        long changedPopTime = current;
        long changedInvisibleTime = 20000;
        long offset = 100L;

        consumerService.getPopConsumerStore().start();
        Mockito.when(brokerController.getSubscriptionGroupManager().containsSubscriptionGroup(groupId)).thenReturn(true);

        // Test with suspend = true
        consumerService.changeInvisibilityDuration(popTime, invisibleTime, changedPopTime,
            changedInvisibleTime, groupId, topicId, queueId, offset, true);

        // Verify that the record was written with suspend = true
        List<PopConsumerRecord> records = consumerService.getPopConsumerStore()
            .scanExpiredRecords(0, changedPopTime + changedInvisibleTime + 1000, 10);
        Assert.assertFalse("Should have at least one record", records.isEmpty());
        PopConsumerRecord ckRecord = records.stream()
            .filter(r -> r.getOffset() == offset && r.getPopTime() == changedPopTime)
            .findFirst()
            .orElse(null);
        Assert.assertNotNull("Should find the checkpoint record", ckRecord);
        Assert.assertTrue("Suspend flag should be true", ckRecord.isSuspend());
        Assert.assertEquals("GroupId should match", groupId, ckRecord.getGroupId());
        Assert.assertEquals("TopicId should match", topicId, ckRecord.getTopicId());
        Assert.assertEquals("QueueId should match", queueId, ckRecord.getQueueId());
        Assert.assertEquals("Offset should match", offset, ckRecord.getOffset());

        consumerService.shutdown();
    }

    @Test
    public void testChangeInvisibilityDurationWithSuspendFalse() {
        long current = System.currentTimeMillis();
        long popTime = current - 1000;
        long invisibleTime = 10000;
        long changedPopTime = current;
        long changedInvisibleTime = 20000;
        long offset = 200L;

        consumerService.getPopConsumerStore().start();
        Mockito.when(brokerController.getSubscriptionGroupManager().containsSubscriptionGroup(groupId)).thenReturn(true);

        // Test with suspend = false
        consumerService.changeInvisibilityDuration(popTime, invisibleTime, changedPopTime,
            changedInvisibleTime, groupId, topicId, queueId, offset, false);

        // Verify that the record was written with suspend = false
        List<PopConsumerRecord> records = consumerService.getPopConsumerStore()
            .scanExpiredRecords(0, changedPopTime + changedInvisibleTime + 1000, 10);
        Assert.assertFalse("Should have at least one record", records.isEmpty());
        PopConsumerRecord ckRecord = records.stream()
            .filter(r -> r.getOffset() == offset && r.getPopTime() == changedPopTime)
            .findFirst()
            .orElse(null);
        Assert.assertNotNull("Should find the checkpoint record", ckRecord);
        Assert.assertFalse("Suspend flag should be false", ckRecord.isSuspend());
        Assert.assertEquals("GroupId should match", groupId, ckRecord.getGroupId());
        Assert.assertEquals("TopicId should match", topicId, ckRecord.getTopicId());
        Assert.assertEquals("QueueId should match", queueId, ckRecord.getQueueId());
        Assert.assertEquals("Offset should match", offset, ckRecord.getOffset());

        consumerService.shutdown();
    }

    @Test
    public void testReviveRetryWithSuspendTrue() {
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(null);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, 0)).thenReturn(-1L);

        consumerService.createRetryTopicIfNeeded(groupId, topicId);
        consumerService.clearCache(groupId, topicId, queueId);

        // Create message with reconsumeTimes = 2
        MessageExt messageExt = new MessageExt();
        messageExt.setBody("body".getBytes());
        messageExt.setBornTimestamp(System.currentTimeMillis());
        messageExt.setFlag(0);
        messageExt.setSysFlag(0);
        messageExt.setReconsumeTimes(2);
        messageExt.putUserProperty("key", "value");

        // Create record with suspend = true
        PopConsumerRecord record = new PopConsumerRecord();
        record.setTopicId(topicId);
        record.setGroupId(groupId);
        record.setQueueId(queueId);
        record.setPopTime(System.currentTimeMillis());
        record.setInvisibleTime(30000);
        record.setOffset(100L);
        record.setSuspend(true);

        Mockito.when(brokerController.getBrokerStatsManager()).thenReturn(Mockito.mock(BrokerStatsManager.class));
        EscapeBridge escapeBridge = Mockito.mock(EscapeBridge.class);
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(escapeBridge);

        // Capture the MessageExtBrokerInner to verify reconsumeTimes
        ArgumentCaptor<MessageExtBrokerInner> messageCaptor =
            ArgumentCaptor.forClass(MessageExtBrokerInner.class);
        Mockito.when(escapeBridge.putMessageToSpecificQueue(messageCaptor.capture()))
            .thenReturn(new PutMessageResult(
                PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));

        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        Mockito.doNothing().when(consumerServiceSpy).createRetryTopicIfNeeded(any(), any());
        Assert.assertTrue("Revive should succeed", consumerServiceSpy.reviveRetry(record, messageExt));

        // Verify that reconsumeTimes was NOT incremented (should remain 2)
        MessageExtBrokerInner capturedMessage = messageCaptor.getValue();
        Assert.assertNotNull("Message should be captured", capturedMessage);
        Assert.assertEquals("ReconsumeTimes should remain 2 when suspend=true", 2, capturedMessage.getReconsumeTimes());
    }

    @Test
    public void testReviveRetryWithSuspendFalse() {
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(null);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, 0)).thenReturn(-1L);

        consumerService.createRetryTopicIfNeeded(groupId, topicId);
        consumerService.clearCache(groupId, topicId, queueId);

        // Create message with reconsumeTimes = 2
        MessageExt messageExt = new MessageExt();
        messageExt.setBody("body".getBytes());
        messageExt.setBornTimestamp(System.currentTimeMillis());
        messageExt.setFlag(0);
        messageExt.setSysFlag(0);
        messageExt.setReconsumeTimes(2);
        messageExt.putUserProperty("key", "value");

        // Create record with suspend = false
        PopConsumerRecord record = new PopConsumerRecord();
        record.setTopicId(topicId);
        record.setGroupId(groupId);
        record.setQueueId(queueId);
        record.setPopTime(System.currentTimeMillis());
        record.setInvisibleTime(30000);
        record.setOffset(200L);
        record.setSuspend(false);

        Mockito.when(brokerController.getBrokerStatsManager()).thenReturn(Mockito.mock(BrokerStatsManager.class));
        EscapeBridge escapeBridge = Mockito.mock(EscapeBridge.class);
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(escapeBridge);

        // Capture the MessageExtBrokerInner to verify reconsumeTimes
        ArgumentCaptor<MessageExtBrokerInner> messageCaptor =
            ArgumentCaptor.forClass(MessageExtBrokerInner.class);
        Mockito.when(escapeBridge.putMessageToSpecificQueue(messageCaptor.capture()))
            .thenReturn(new PutMessageResult(
                PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));

        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        Mockito.doNothing().when(consumerServiceSpy).createRetryTopicIfNeeded(any(), any());
        Assert.assertTrue("Revive should succeed", consumerServiceSpy.reviveRetry(record, messageExt));

        // Verify that reconsumeTimes was incremented (should be 3)
        MessageExtBrokerInner capturedMessage = messageCaptor.getValue();
        Assert.assertNotNull("Message should be captured", capturedMessage);
        Assert.assertEquals("ReconsumeTimes should be incremented to 3 when suspend=false", 3, capturedMessage.getReconsumeTimes());
    }

    @Test
    public void testReviveRetryWithSuspendTrueMultipleTimes() {
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(null);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, 0)).thenReturn(-1L);

        consumerService.createRetryTopicIfNeeded(groupId, topicId);
        consumerService.clearCache(groupId, topicId, queueId);

        // Create message with reconsumeTimes = 0
        MessageExt messageExt = new MessageExt();
        messageExt.setBody("body".getBytes());
        messageExt.setBornTimestamp(System.currentTimeMillis());
        messageExt.setFlag(0);
        messageExt.setSysFlag(0);
        messageExt.setReconsumeTimes(0);
        messageExt.putUserProperty("key", "value");

        Mockito.when(brokerController.getBrokerStatsManager()).thenReturn(Mockito.mock(BrokerStatsManager.class));
        EscapeBridge escapeBridge = Mockito.mock(EscapeBridge.class);
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(escapeBridge);

        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        Mockito.doNothing().when(consumerServiceSpy).createRetryTopicIfNeeded(any(), any());

        // Simulate multiple nacks with suspend = true
        for (int i = 0; i < 3; i++) {
            PopConsumerRecord record = new PopConsumerRecord();
            record.setTopicId(topicId);
            record.setGroupId(groupId);
            record.setQueueId(queueId);
            record.setPopTime(System.currentTimeMillis());
            record.setInvisibleTime(30000);
            record.setOffset(300L + i);
            record.setSuspend(true);

            // Capture the MessageExtBrokerInner to verify reconsumeTimes
            org.mockito.ArgumentCaptor<MessageExtBrokerInner> messageCaptor =
                org.mockito.ArgumentCaptor.forClass(MessageExtBrokerInner.class);
            Mockito.when(escapeBridge.putMessageToSpecificQueue(messageCaptor.capture()))
                .thenReturn(new PutMessageResult(
                    PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));

            Assert.assertTrue("Revive should succeed", consumerServiceSpy.reviveRetry(record, messageExt));

            // Verify that reconsumeTimes remains 0 (not incremented)
            MessageExtBrokerInner capturedMessage = messageCaptor.getValue();
            Assert.assertNotNull("Message should be captured", capturedMessage);
            Assert.assertEquals("ReconsumeTimes should remain 0 after " + (i + 1) + " nacks with suspend=true",
                0, capturedMessage.getReconsumeTimes());

            // Update messageExt for next iteration (simulate the message being re-consumed)
            messageExt.setReconsumeTimes(capturedMessage.getReconsumeTimes());
        }
    }

    @Test
    public void testReviveRetryWithSuspendFalseMultipleTimes() {
        Mockito.when(brokerController.getTopicConfigManager().selectTopicConfig(topicId)).thenReturn(null);
        Mockito.when(brokerController.getConsumerOffsetManager().queryOffset(groupId, topicId, 0)).thenReturn(-1L);

        consumerService.createRetryTopicIfNeeded(groupId, topicId);
        consumerService.clearCache(groupId, topicId, queueId);

        // Create message with reconsumeTimes = 0
        MessageExt messageExt = new MessageExt();
        messageExt.setBody("body".getBytes());
        messageExt.setBornTimestamp(System.currentTimeMillis());
        messageExt.setFlag(0);
        messageExt.setSysFlag(0);
        messageExt.setReconsumeTimes(0);
        messageExt.putUserProperty("key", "value");

        Mockito.when(brokerController.getBrokerStatsManager()).thenReturn(Mockito.mock(BrokerStatsManager.class));
        EscapeBridge escapeBridge = Mockito.mock(EscapeBridge.class);
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(escapeBridge);

        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);
        Mockito.doNothing().when(consumerServiceSpy).createRetryTopicIfNeeded(any(), any());

        // Simulate multiple nacks with suspend = false
        for (int i = 0; i < 3; i++) {
            PopConsumerRecord record = new PopConsumerRecord();
            record.setTopicId(topicId);
            record.setGroupId(groupId);
            record.setQueueId(queueId);
            record.setPopTime(System.currentTimeMillis());
            record.setInvisibleTime(30000);
            record.setOffset(400L + i);
            record.setSuspend(false);

            // Capture the MessageExtBrokerInner to verify reconsumeTimes
            org.mockito.ArgumentCaptor<MessageExtBrokerInner> messageCaptor =
                org.mockito.ArgumentCaptor.forClass(MessageExtBrokerInner.class);
            Mockito.when(escapeBridge.putMessageToSpecificQueue(messageCaptor.capture()))
                .thenReturn(new PutMessageResult(
                    PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));

            Assert.assertTrue("Revive should succeed", consumerServiceSpy.reviveRetry(record, messageExt));

            // Verify that reconsumeTimes is incremented each time
            MessageExtBrokerInner capturedMessage = messageCaptor.getValue();
            Assert.assertNotNull("Message should be captured", capturedMessage);
            Assert.assertEquals("ReconsumeTimes should be " + (i + 1) + " after " + (i + 1) + " nacks with suspend=false",
                i + 1, capturedMessage.getReconsumeTimes());

            // Update messageExt for next iteration (simulate the message being re-consumed)
            messageExt.setReconsumeTimes(capturedMessage.getReconsumeTimes());
        }
    }

    @Test
    public void reviveShouldNotAbortBatchWhenGetMessageFailsExceptionally() {
        // A single getMessageAsync that completes exceptionally (e.g. a transient remote read
        // failure via the escape bridge) must not abort the whole revive batch. Before the fix,
        // revive(record) had no exceptionally handler, so the exception propagated through
        // allOf(...).join(), skipping writeRecords/deleteRecords and throwing out of revive().
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(anyString())).thenReturn(true);
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);

        consumerService.getPopConsumerStore().start();

        long popTime = 1000000000L;
        long invisibleTime = 60 * 1000L;
        PopConsumerRecord record = new PopConsumerRecord();
        record.setPopTime(popTime);
        record.setInvisibleTime(invisibleTime);
        record.setTopicId("topic");
        record.setGroupId("group");
        record.setQueueId(0);
        record.setOffset(0);
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(record));

        // getMessageAsync completes exceptionally to simulate a remote read failure.
        CompletableFuture<Triple<MessageExt, String, Boolean>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("simulated remote read failure"));
        Mockito.doReturn(failed).when(consumerServiceSpy).getMessageAsync(any(PopConsumerRecord.class));

        long visibleTimestamp = popTime + invisibleTime;

        // revive must not throw, and the batch bookkeeping must still run: the record is consumed
        // from the scan window (deleteRecords ran) instead of the whole batch being aborted.
        Assert.assertEquals(1, consumerServiceSpy.revive(new AtomicLong(visibleTimestamp), 1));
        Assert.assertEquals(0, consumerService.getPopConsumerStore()
            .scanExpiredRecords(0, visibleTimestamp, 1).size());

        consumerService.shutdown();
    }

    @Test
    public void reviveShouldIsolateSynchronousReadFailureAndNotBlockHealthyRecords() {
        // A record whose read fails *synchronously* (getMessageAsync throwing before it returns a
        // future, e.g. DefaultMessageStore.getMessage throwing inside completedFuture(getMessage(...)))
        // must not abort the whole revive batch. The per-record .exceptionally handler does NOT cover
        // this path, because the throw happens before the thenCompose/exceptionally chain is attached;
        // the batch loop caught it and rethrew as RuntimeException, skipping writeRecords/deleteRecords
        // and blocking the healthy records in the same batch (head-of-line blocking).
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(anyString())).thenReturn(true);
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);

        consumerService.getPopConsumerStore().start();

        long popTime = 1000000000L;
        long invisibleTime = 60 * 1000L;

        // record at offset 0 -> read fails synchronously; record at offset 1 -> healthy.
        PopConsumerRecord bad = new PopConsumerRecord();
        bad.setPopTime(popTime);
        bad.setInvisibleTime(invisibleTime);
        bad.setTopicId("topic");
        bad.setGroupId("group");
        bad.setQueueId(0);
        bad.setOffset(0);
        PopConsumerRecord healthy = new PopConsumerRecord();
        healthy.setPopTime(popTime);
        healthy.setInvisibleTime(invisibleTime);
        healthy.setTopicId("topic");
        healthy.setGroupId("group");
        healthy.setQueueId(0);
        healthy.setOffset(1);
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(bad));
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(healthy));

        // bad record: getMessageAsync throws synchronously (not an exceptionally-completed future).
        Mockito.doThrow(new RuntimeException("simulated synchronous read failure"))
            .when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
                (PopConsumerRecord r) -> r != null && r.getOffset() == 0L));
        // healthy record: read returns no message needing retry -> revive succeeds.
        Mockito.doReturn(CompletableFuture.completedFuture(Triple.of((MessageExt) null, "", false)))
            .when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
                (PopConsumerRecord r) -> r != null && r.getOffset() == 1L));

        long visibleTimestamp = popTime + invisibleTime;

        // revive must process the whole batch (returns 2) without throwing, and both original records
        // must be consumed from the scan window (deleteRecords ran) - proving the failed record was
        // isolated and the healthy record was not blocked.
        Assert.assertEquals(2, consumerServiceSpy.revive(new AtomicLong(visibleTimestamp), 10));
        Assert.assertEquals(0, consumerService.getPopConsumerStore()
            .scanExpiredRecords(0, visibleTimestamp, 10).size());

        consumerService.shutdown();
    }

    @Test
    public void reviveShouldSurviveIncidentalInterruptWhileAcquiringSemaphore() throws Exception {
        // An incidental interrupt while waiting on the per-batch semaphore used to restore the
        // interrupt flag and abort the batch. Because shutdown stops this service with the
        // stopped flag rather than interruption, and ServiceThread.waitForRunning preserves the
        // interrupt status, the restored flag made every later acquire() throw again and left
        // the revive service in a permanent busy loop. An incidental interrupt must be consumed
        // and the batch must finish normally.
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(anyString())).thenReturn(true);
        brokerController.getBrokerConfig().setPopReviveConcurrency(1);
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);

        consumerService.getPopConsumerStore().start();

        long popTime = 1000000000L;
        long invisibleTime = 60 * 1000L;
        PopConsumerRecord first = new PopConsumerRecord(popTime, "group", "topic", 0,
            PopConsumerRecord.RetryType.NORMAL_TOPIC.getCode(), invisibleTime, 0, attemptId);
        PopConsumerRecord second = new PopConsumerRecord(popTime, "group", "topic", 0,
            PopConsumerRecord.RetryType.NORMAL_TOPIC.getCode(), invisibleTime, 1, attemptId);
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(first));
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(second));

        // the first read never completes until released, so the single permit stays taken and
        // the worker blocks inside semaphore.acquire() for the second record
        CompletableFuture<Triple<MessageExt, String, Boolean>> gate = new CompletableFuture<>();
        CountDownLatch firstReadStarted = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            firstReadStarted.countDown();
            return gate;
        }).when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
            (PopConsumerRecord r) -> r != null && r.getOffset() == 0L));
        Mockito.doReturn(CompletableFuture.completedFuture(Triple.of((MessageExt) null, "", false)))
            .when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
                (PopConsumerRecord r) -> r != null && r.getOffset() == 1L));

        long visibleTimestamp = popTime + invisibleTime;
        AtomicLong reviveCount = new AtomicLong(-1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                reviveCount.set(consumerServiceSpy.revive(new AtomicLong(visibleTimestamp), 10));
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "revive-interrupt-test");
        worker.start();

        Assert.assertTrue(firstReadStarted.await(5, TimeUnit.SECONDS));
        long deadline = System.currentTimeMillis() + 5000;
        while (worker.getState() != Thread.State.WAITING && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        Assert.assertEquals(Thread.State.WAITING, worker.getState());

        // the incidental interrupt, then release the outstanding operation
        worker.interrupt();
        Thread.sleep(100);
        gate.complete(Triple.of((MessageExt) null, "", false));

        worker.join(TimeUnit.SECONDS.toMillis(10));
        Assert.assertFalse(worker.isAlive());
        Assert.assertNull("revive must not abort on an incidental interrupt", thrown.get());
        Assert.assertEquals(2, reviveCount.get());
        Assert.assertEquals(0, consumerService.getPopConsumerStore()
            .scanExpiredRecords(0, visibleTimestamp, 10).size());

        consumerService.shutdown();
    }

    @Test
    public void reviveBackoffRecordShouldPreserveSuspendFlag() {
        // When a revive failure is converted to false, the backoff record was built with the
        // eight-argument PopConsumerRecord constructor, which defaults suspend to false. For a
        // record created with suspend=true (changeInvisibilityDuration), losing the flag makes a
        // later successful reviveRetry increment reconsumeTimes although the failure was only
        // transient. Both the synchronous and the asynchronous failure paths must preserve it.
        Mockito.when(brokerController.getEscapeBridge()).thenReturn(Mockito.mock(EscapeBridge.class));
        Mockito.when(brokerController.getSubscriptionGroupManager()
            .containsSubscriptionGroup(anyString())).thenReturn(true);
        PopConsumerService consumerServiceSpy = Mockito.spy(consumerService);

        consumerService.getPopConsumerStore().start();

        long popTime = 1000000000L;
        long invisibleTime = 60 * 1000L;
        PopConsumerRecord asyncFail = new PopConsumerRecord(popTime, "group", "topic", 0,
            PopConsumerRecord.RetryType.NORMAL_TOPIC.getCode(), invisibleTime, 0, attemptId, true);
        PopConsumerRecord syncFail = new PopConsumerRecord(popTime, "group", "topic", 0,
            PopConsumerRecord.RetryType.NORMAL_TOPIC.getCode(), invisibleTime, 1, attemptId, true);
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(asyncFail));
        consumerService.getPopConsumerStore().writeRecords(Collections.singletonList(syncFail));

        CompletableFuture<Triple<MessageExt, String, Boolean>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("simulated async read failure"));
        Mockito.doReturn(failed).when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
            (PopConsumerRecord r) -> r != null && r.getOffset() == 0L));
        Mockito.doThrow(new RuntimeException("simulated sync read failure"))
            .when(consumerServiceSpy).getMessageAsync(Mockito.argThat(
                (PopConsumerRecord r) -> r != null && r.getOffset() == 1L));

        long visibleTimestamp = popTime + invisibleTime;
        Assert.assertEquals(2, consumerServiceSpy.revive(new AtomicLong(visibleTimestamp), 10));

        // the originals are consumed and replaced by backoff records that keep suspend=true
        List<PopConsumerRecord> retryRecords = consumerService.getPopConsumerStore().scanExpiredRecords(
            0, System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1), 10);
        Assert.assertEquals(2, retryRecords.size());
        for (PopConsumerRecord retryRecord : retryRecords) {
            Assert.assertEquals(1, retryRecord.getAttemptTimes());
            Assert.assertTrue("suspend flag must be preserved in the backoff record", retryRecord.isSuspend());
        }

        consumerService.shutdown();
    }
}