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

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import org.apache.commons.codec.DecoderException;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.metrics.BrokerMetricsManager;
import org.apache.rocketmq.common.AbortProcessException;
import org.apache.rocketmq.broker.mqtrace.ConsumeMessageContext;
import org.apache.rocketmq.broker.mqtrace.ConsumeMessageHook;
import org.apache.rocketmq.broker.mqtrace.SendMessageContext;
import org.apache.rocketmq.broker.mqtrace.SendMessageHook;
import org.apache.rocketmq.broker.subscription.SubscriptionGroupManager;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.broker.transaction.TransactionalMessageService;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MQVersion;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageClientIDSetter;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageExtBrokerInner;
import org.apache.rocketmq.common.producer.RecallMessageHandle;
import org.apache.rocketmq.common.sysflag.MessageSysFlag;
import org.apache.rocketmq.common.topic.TopicValidator;
import org.apache.rocketmq.remoting.exception.RemotingCommandException;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.ConsumerSendMsgBackRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.SendMessageRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.SendMessageResponseHeader;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.apache.rocketmq.store.AppendMessageResult;
import org.apache.rocketmq.store.AppendMessageStatus;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.PutMessageResult;
import org.apache.rocketmq.store.PutMessageStatus;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.MockitoJUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.apache.rocketmq.broker.metrics.BrokerMetricsConstant.LABEL_CONSUMER_GROUP;
import static org.apache.rocketmq.broker.metrics.BrokerMetricsConstant.LABEL_TOPIC;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;

@RunWith(MockitoJUnitRunner.class)
public class SendMessageProcessorTest {
    private SendMessageProcessor sendMessageProcessor;
    @Mock
    private ChannelHandlerContext handlerContext;
    @Mock
    private Channel channel;
    @Spy
    private BrokerConfig brokerConfig;
    @Spy
    private BrokerController brokerController = new BrokerController(new BrokerConfig(), new NettyServerConfig(),
        new NettyClientConfig(), new MessageStoreConfig());
    @Mock
    private MessageStore messageStore;

    @Mock
    private TransactionalMessageService transactionMsgService;

    private String topic = "FooBar";
    private String group = "FooBarGroup";

    @Before
    public void init() {
        brokerController.setMessageStore(messageStore);
        // Initialize BrokerMetricsManager to prevent NPE in tests
        brokerController.setBrokerMetricsManager(new BrokerMetricsManager(brokerController));
        TopicConfigManager topicConfigManager = new TopicConfigManager(brokerController);
        topicConfigManager.getTopicConfigTable().put(topic, new TopicConfig(topic));
        SubscriptionGroupManager subscriptionGroupManager = new SubscriptionGroupManager(brokerController);
        when(brokerController.getSubscriptionGroupManager()).thenReturn(subscriptionGroupManager);
        when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);
        when(brokerController.getPutMessageFutureExecutor()).thenReturn(Executors.newSingleThreadExecutor());
        when(brokerController.getBrokerConfig()).thenReturn(brokerConfig);
        when(messageStore.now()).thenReturn(System.currentTimeMillis());
        when(channel.remoteAddress()).thenReturn(new InetSocketAddress(1024));
        when(handlerContext.channel()).thenReturn(channel);
        when(messageStore.lookMessageByOffset(anyLong())).thenReturn(new MessageExt());
        sendMessageProcessor = new SendMessageProcessor(brokerController);
    }

    @Test
    public void testProcessRequest() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK))));
        assertPutResult(ResponseCode.SUCCESS);
    }

    @Test
    public void testRejectDirectSendToTimerTopic() throws Exception {
        SendMessageRequestHeader header = createSendMsgRequestHeader();
        header.setTopic(TopicValidator.RMQ_SYS_WHEEL_TIMER_TOPIC);
        header.setQueueId(0);
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, header);
        request.setBody(new byte[] {'a'});
        request.makeCustomHeaderToNet();

        RemotingCommand response = sendMessageProcessor.processRequest(handlerContext, request);

        assertThat(response.getCode()).isEqualTo(ResponseCode.NO_PERMISSION);
    }

    @Test
    public void testRejectClientSuppliedTimerDeleteKey() throws Exception {
        SendMessageRequestHeader header = createSendMsgRequestHeader();
        header.setProperties(MessageDecoder.messageProperties2String(
            Collections.singletonMap(MessageConst.PROPERTY_TIMER_DEL_UNIQKEY, "victim-key")));
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, header);
        request.setBody(new byte[] {'a'});
        request.makeCustomHeaderToNet();

        RemotingCommand response = RemotingCommand.createResponseCommand(null);
        response.setCode(-1);
        sendMessageProcessor.msgCheck(handlerContext, header, request, response);

        assertThat(response.getCode()).isEqualTo(ResponseCode.MESSAGE_ILLEGAL);
    }

    @Test
    public void testRejectScheduledBatchWithEmbeddedTimerProperties() throws Exception {
        SendMessageRequestHeader header = createSendMsgRequestHeader();
        header.setBatch(true);
        header.setProperties(MessageDecoder.messageProperties2String(
            Collections.singletonMap(MessageConst.PROPERTY_TIMER_DELIVER_MS,
                String.valueOf(System.currentTimeMillis() + 5000))));
        Message child = new Message(topic, new byte[] {'a'});
        MessageAccessor.putProperty(child, MessageConst.PROPERTY_TIMER_DEL_UNIQKEY, "victim-key");
        MessageAccessor.putProperty(child, MessageConst.PROPERTY_TIMER_OUT_MS,
            String.valueOf(System.currentTimeMillis() + 5000));
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, header);
        request.setBody(MessageDecoder.encodeMessages(Collections.singletonList(child)));
        request.makeCustomHeaderToNet();

        RemotingCommand response = RemotingCommand.createResponseCommand(null);
        response.setCode(-1);
        sendMessageProcessor.msgCheck(handlerContext, header, request, response);

        assertThat(response.getCode()).isEqualTo(ResponseCode.MESSAGE_ILLEGAL);
    }

    @Test
    public void testRejectOtherScheduledBatchProperties() {
        String[] delayProperties = {
            MessageConst.PROPERTY_DELAY_TIME_LEVEL,
            MessageConst.PROPERTY_TIMER_DELAY_MS,
            MessageConst.PROPERTY_TIMER_DELAY_SEC
        };
        for (String property : delayProperties) {
            SendMessageRequestHeader header = createSendMsgRequestHeader();
            header.setBatch(true);
            header.setProperties(MessageDecoder.messageProperties2String(
                Collections.singletonMap(property, "5")));
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, header);
            request.setBody(new byte[] {'a'});
            RemotingCommand response = RemotingCommand.createResponseCommand(null);
            response.setCode(-1);

            sendMessageProcessor.msgCheck(handlerContext, header, request, response);

            assertThat(response.getCode()).as(property).isEqualTo(ResponseCode.MESSAGE_ILLEGAL);
        }
    }

    @Test
    public void testProcessRequest_WithHook() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK))));
        List<SendMessageHook> sendMessageHookList = new ArrayList<>();
        final SendMessageContext[] sendMessageContext = new SendMessageContext[1];
        SendMessageHook sendMessageHook = new SendMessageHook() {
            @Override
            public String hookName() {
                return null;
            }

            @Override
            public void sendMessageBefore(SendMessageContext context) {
                sendMessageContext[0] = context;
            }

            @Override
            public void sendMessageAfter(SendMessageContext context) {

            }
        };
        sendMessageHookList.add(sendMessageHook);
        sendMessageProcessor.registerSendMessageHook(sendMessageHookList);
        assertPutResult(ResponseCode.SUCCESS);
        assertThat(sendMessageContext[0]).isNotNull();
        assertThat(sendMessageContext[0].getTopic()).isEqualTo(topic);
        assertThat(sendMessageContext[0].getProducerGroup()).isEqualTo(group);
    }

    @Test
    public void testProcessRequest_FlushTimeOut() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.FLUSH_DISK_TIMEOUT, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.FLUSH_DISK_TIMEOUT);
    }

    @Test
    public void testProcessRequest_MessageIllegal() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.MESSAGE_ILLEGAL, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.MESSAGE_ILLEGAL);
    }

    @Test
    public void testProcessRequest_CreateMappedFileFailed() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.CREATE_MAPPED_FILE_FAILED, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.SYSTEM_ERROR);
    }

    @Test
    public void testProcessRequest_FlushSlaveTimeout() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.FLUSH_SLAVE_TIMEOUT, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.FLUSH_SLAVE_TIMEOUT);
    }

    @Test
    public void testProcessRequest_PageCacheBusy() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.OS_PAGE_CACHE_BUSY, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.SYSTEM_BUSY);
    }

    @Test
    public void testProcessRequest_PropertiesTooLong() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.PROPERTIES_SIZE_EXCEEDED, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.MESSAGE_ILLEGAL);
    }

    @Test
    public void testProcessRequest_ServiceNotAvailable() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.SERVICE_NOT_AVAILABLE, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.SERVICE_NOT_AVAILABLE);
    }

    @Test
    public void testProcessRequest_SlaveNotAvailable() throws Exception {
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).
            thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.SLAVE_NOT_AVAILABLE, new AppendMessageResult(AppendMessageStatus.UNKNOWN_ERROR))));
        assertPutResult(ResponseCode.SLAVE_NOT_AVAILABLE);
    }

    @Test
    public void testProcessRequest_WithMsgBack() throws Exception {
        when(messageStore.putMessage(any(MessageExtBrokerInner.class))).
            thenReturn(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));
        final RemotingCommand request = createSendMsgBackCommand(RequestCode.CONSUMER_SEND_MSG_BACK);

        sendMessageProcessor = new SendMessageProcessor(brokerController);
        final RemotingCommand response = sendMessageProcessor.processRequest(handlerContext, request);
        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
    }

    @Test
    public void testProcessRequest_Transaction() throws RemotingCommandException {
        brokerController.setTransactionalMessageService(transactionMsgService);
        when(brokerController.getTransactionalMessageService().asyncPrepareMessage(any(MessageExtBrokerInner.class)))
            .thenReturn(CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK))));
        RemotingCommand request = createSendTransactionMsgCommand(RequestCode.SEND_MESSAGE);
        final RemotingCommand[] response = new RemotingCommand[1];
        doAnswer(invocation -> {
            response[0] = invocation.getArgument(0);
            return null;
        }).when(channel).writeAndFlush(any(Object.class));
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            RemotingCommand responseToReturn = sendMessageProcessor.processRequest(handlerContext, request);
            if (responseToReturn != null) {
                assertThat(response[0]).isNull();
                response[0] = responseToReturn;
            }

            if (response[0] == null) {
                return false;
            }
            assertThat(response[0].getCode()).isEqualTo(ResponseCode.SUCCESS);
            assertThat(response[0].getOpaque()).isEqualTo(request.getOpaque());
            return true;
        });
    }

    @Test
    public void testProcessRequest_WithAbortProcessSendMessageBeforeHook() throws Exception {
        List<SendMessageHook> sendMessageHookList = new ArrayList<>();
        final SendMessageContext[] sendMessageContext = new SendMessageContext[1];
        SendMessageHook sendMessageHook = new SendMessageHook() {
            @Override
            public String hookName() {
                return null;
            }

            @Override
            public void sendMessageBefore(SendMessageContext context) {
                sendMessageContext[0] = context;
                throw new AbortProcessException(ResponseCode.FLOW_CONTROL, "flow control test");
            }

            @Override
            public void sendMessageAfter(SendMessageContext context) {

            }
        };
        sendMessageHookList.add(sendMessageHook);
        sendMessageProcessor.registerSendMessageHook(sendMessageHookList);
        assertPutResult(ResponseCode.FLOW_CONTROL);
        assertThat(sendMessageContext[0]).isNotNull();
        assertThat(sendMessageContext[0].getTopic()).isEqualTo(topic);
        assertThat(sendMessageContext[0].getProducerGroup()).isEqualTo(group);
    }

    @Test
    public void testProcessRequest_WithMsgBackWithConsumeMessageAfterHook() throws Exception {
        when(messageStore.putMessage(any(MessageExtBrokerInner.class))).
            thenReturn(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK)));
        final RemotingCommand request = createSendMsgBackCommand(RequestCode.CONSUMER_SEND_MSG_BACK);

        sendMessageProcessor = new SendMessageProcessor(brokerController);
        List<ConsumeMessageHook> consumeMessageHookList = new ArrayList<>();
        final ConsumeMessageContext[] messageContext = new ConsumeMessageContext[1];
        ConsumeMessageHook consumeMessageHook = new ConsumeMessageHook() {
            @Override
            public String hookName() {
                return "TestHook";
            }

            @Override
            public void consumeMessageBefore(ConsumeMessageContext context) {

            }

            @Override
            public void consumeMessageAfter(ConsumeMessageContext context) {
                messageContext[0] = context;
                throw new AbortProcessException(ResponseCode.FLOW_CONTROL, "flow control test");
            }
        };
        consumeMessageHookList.add(consumeMessageHook);
        sendMessageProcessor.registerConsumeMessageHook(consumeMessageHookList);
        final RemotingCommand response = sendMessageProcessor.processRequest(handlerContext, request);
        assertThat(response).isNotNull();
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
    }

    @Test
    public void testAttachRecallHandle_skip() {
        MessageExt message = new MessageExt();
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_BATCH_MESSAGE, null);
        sendMessageProcessor.attachRecallHandle(request, message, new SendMessageResponseHeader());

        request = RemotingCommand.createRequestCommand(RequestCode.CONSUMER_SEND_MSG_BACK, null);
        sendMessageProcessor.attachRecallHandle(request, message, new SendMessageResponseHeader());

        request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, null);
        sendMessageProcessor.attachRecallHandle(request, message, new SendMessageResponseHeader());

        request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE_V2, null);
        sendMessageProcessor.attachRecallHandle(request, message, new SendMessageResponseHeader());

        verify(brokerConfig, times(0)).getBrokerName();
    }

    @Test
    public void testAttachRecallHandle_doAttach() throws DecoderException {
        int[] precisionSet = {100, 200, 500, 1000};
        SendMessageResponseHeader responseHeader = new SendMessageResponseHeader();
        String id = MessageClientIDSetter.createUniqID();
        long timestamp = System.currentTimeMillis();

        for (int precisionMs : precisionSet) {
            long deliverMs = floor(timestamp, precisionMs);
            MessageExt message = new MessageExt();
            MessageAccessor.putProperty(message, MessageConst.PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, id);
            MessageAccessor.putProperty(message, MessageConst.PROPERTY_TIMER_OUT_MS, String.valueOf(deliverMs));
            MessageAccessor.putProperty(message, MessageConst.PROPERTY_REAL_TOPIC, topic);

            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE_V2, null);
            sendMessageProcessor.attachRecallHandle(request, message, responseHeader);
            Assert.assertNotNull(responseHeader.getRecallHandle());
            RecallMessageHandle.HandleV1 v1 =
                (RecallMessageHandle.HandleV1) RecallMessageHandle.decodeHandle(responseHeader.getRecallHandle());
            Assert.assertEquals(id, v1.getMessageId());
            Assert.assertEquals(topic, v1.getTopic());
            Assert.assertEquals(deliverMs + 1, Long.parseLong(v1.getTimestampStr()));
            Assert.assertEquals(deliverMs, floor(Long.valueOf(v1.getTimestampStr()), precisionMs));
        }
    }

    private long floor(long deliverMs, int precisionMs) {
        assert precisionMs > 0;
        if (deliverMs % precisionMs == 0) {
            deliverMs -= precisionMs;
        } else {
            deliverMs = deliverMs / precisionMs * precisionMs;
        }
        return deliverMs;
    }

    private RemotingCommand createSendTransactionMsgCommand(int requestCode) {
        SendMessageRequestHeader header = createSendMsgRequestHeader();
        int sysFlag = header.getSysFlag();
        Map<String, String> oriProps = MessageDecoder.string2messageProperties(header.getProperties());
        oriProps.put(MessageConst.PROPERTY_TRANSACTION_PREPARED, "true");
        header.setProperties(MessageDecoder.messageProperties2String(oriProps));
        sysFlag |= MessageSysFlag.TRANSACTION_PREPARED_TYPE;
        header.setSysFlag(sysFlag);
        RemotingCommand request = RemotingCommand.createRequestCommand(requestCode, header);
        request.setBody(new byte[] {'a'});
        request.makeCustomHeaderToNet();
        return request;
    }

    @Test
    public void testSendRetryMessageToDLQ_metricLabeledWithConsumerGroupAndOriginTopic() throws Exception {
        Attributes attributes = sendRetryMessageExceedingMaxReconsumeTimes(topic);
        assertThat(attributes.get(AttributeKey.stringKey(LABEL_CONSUMER_GROUP))).isEqualTo(group);
        assertThat(attributes.get(AttributeKey.stringKey(LABEL_TOPIC))).isEqualTo(topic);
    }

    @Test
    public void testSendRetryMessageToDLQ_metricFallsBackToRetryTopicWithoutOriginTopic() throws Exception {
        Attributes attributes = sendRetryMessageExceedingMaxReconsumeTimes(null);
        assertThat(attributes.get(AttributeKey.stringKey(LABEL_CONSUMER_GROUP))).isEqualTo(group);
        assertThat(attributes.get(AttributeKey.stringKey(LABEL_TOPIC))).isEqualTo(MixAll.getRetryTopic(group));
    }

    /**
     * Simulates a consumer's retry message sent through the client's inner producer (e.g. the orderly consumer
     * reaching max reconsume times), which handleRetryAndDLQ routes to the DLQ, and returns the DLQ metric labels.
     */
    private Attributes sendRetryMessageExceedingMaxReconsumeTimes(String originTopic) throws Exception {
        String retryTopic = MixAll.getRetryTopic(group);
        String dlqTopic = MixAll.getDLQTopic(group);
        brokerController.getTopicConfigManager().getTopicConfigTable().put(retryTopic, new TopicConfig(retryTopic, 1, 1, 6));
        brokerController.getTopicConfigManager().getTopicConfigTable().put(dlqTopic, new TopicConfig(dlqTopic, 1, 1, 6));
        SubscriptionGroupConfig subscriptionGroupConfig = new SubscriptionGroupConfig();
        subscriptionGroupConfig.setGroupName(group);
        brokerController.getSubscriptionGroupManager().getSubscriptionGroupTable().put(group, subscriptionGroupConfig);

        BrokerMetricsManager metricsManager = spy(new BrokerMetricsManager(brokerController));
        LongCounter sendToDlqCounter = mock(LongCounter.class);
        doReturn(sendToDlqCounter).when(metricsManager).getSendToDlqMessages();
        brokerController.setBrokerMetricsManager(metricsManager);
        when(messageStore.asyncPutMessage(any(MessageExtBrokerInner.class))).thenReturn(
            CompletableFuture.completedFuture(new PutMessageResult(PutMessageStatus.PUT_OK, new AppendMessageResult(AppendMessageStatus.PUT_OK))));

        SendMessageRequestHeader requestHeader = createSendMsgRequestHeader();
        requestHeader.setProducerGroup(MixAll.CLIENT_INNER_PRODUCER_GROUP);
        requestHeader.setTopic(retryTopic);
        requestHeader.setQueueId(0);
        requestHeader.setReconsumeTimes(2);
        requestHeader.setMaxReconsumeTimes(1);
        if (originTopic != null) {
            requestHeader.setProperties(MessageDecoder.messageProperties2String(
                Collections.singletonMap(MessageConst.PROPERTY_RETRY_TOPIC, originTopic)));
        }
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, requestHeader);
        // maxReconsumeTimes in the header is only honored for clients >= V3_4_9
        request.setVersion(MQVersion.CURRENT_VERSION);
        request.setBody(new byte[] {'a'});
        request.makeCustomHeaderToNet();

        sendMessageProcessor.processRequest(handlerContext, request);

        ArgumentCaptor<Attributes> captor = ArgumentCaptor.forClass(Attributes.class);
        verify(sendToDlqCounter, timeout(5000)).add(eq(1L), captor.capture());
        return captor.getValue();
    }

    private SendMessageRequestHeader createSendMsgRequestHeader() {
        SendMessageRequestHeader requestHeader = new SendMessageRequestHeader();
        requestHeader.setProducerGroup(group);
        requestHeader.setTopic(topic);
        requestHeader.setDefaultTopic(TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC);
        requestHeader.setDefaultTopicQueueNums(3);
        requestHeader.setQueueId(1);
        requestHeader.setSysFlag(0);
        requestHeader.setBornTimestamp(System.currentTimeMillis());
        requestHeader.setFlag(124);
        requestHeader.setReconsumeTimes(0);
        return requestHeader;
    }

    private RemotingCommand createSendMsgCommand(int requestCode) {
        SendMessageRequestHeader requestHeader = createSendMsgRequestHeader();

        RemotingCommand request = RemotingCommand.createRequestCommand(requestCode, requestHeader);
        request.setBody(new byte[] {'a'});
        request.makeCustomHeaderToNet();
        return request;
    }

    private RemotingCommand createSendMsgBackCommand(int requestCode) {
        ConsumerSendMsgBackRequestHeader requestHeader = new ConsumerSendMsgBackRequestHeader();

        requestHeader.setMaxReconsumeTimes(3);
        requestHeader.setDelayLevel(4);
        requestHeader.setGroup(group);
        requestHeader.setOffset(123L);

        RemotingCommand request = RemotingCommand.createRequestCommand(requestCode, requestHeader);
        request.makeCustomHeaderToNet();
        return request;
    }

    /**
     * We will explain the logic of this method so you can get a better feeling of how to use it: This method assumes
     * that if responseToReturn is not null, then there would be an error, which means the writeAndFlush are never
     * reached. If responseToReturn is null, means everything ok, so writeAndFlush should record the actual response.
     *
     * @param responseCode
     * @throws RemotingCommandException
     */
    private void assertPutResult(int responseCode) throws RemotingCommandException {
        final RemotingCommand request = createSendMsgCommand(RequestCode.SEND_MESSAGE);
        final RemotingCommand[] response = new RemotingCommand[1];
        doAnswer(invocation -> {
            response[0] = invocation.getArgument(0);
            return null;
        }).when(channel).writeAndFlush(any(Object.class));
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            RemotingCommand responseToReturn = sendMessageProcessor.processRequest(handlerContext, request);
            if (responseToReturn != null) {
                assertThat(response[0]).isNull();
                response[0] = responseToReturn;
            }

            if (response[0] == null) {
                return false;
            }
            assertThat(response[0].getCode()).isEqualTo(responseCode);
            assertThat(response[0].getOpaque()).isEqualTo(request.getOpaque());
            return true;
        });
    }
}
