/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.rocketmq.proxy.service.mqclient;

import apache.rocketmq.v2.TelemetryCommand;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.netty.channel.Channel;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.DefaultAttributeMap;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.rocketmq.acl.common.AclSigner;
import org.apache.rocketmq.acl.common.AclUtils;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.auth.authentication.model.User;
import org.apache.rocketmq.auth.authorization.context.DefaultAuthorizationContext;
import org.apache.rocketmq.auth.authorization.enums.Decision;
import org.apache.rocketmq.auth.authorization.factory.AuthorizationFactory;
import org.apache.rocketmq.auth.authorization.model.Acl;
import org.apache.rocketmq.auth.authorization.model.Environment;
import org.apache.rocketmq.auth.authorization.model.Resource;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.client.ClientChannelInfo;
import org.apache.rocketmq.broker.client.ConsumerGroupInfo;
import org.apache.rocketmq.broker.client.ProducerManager;
import org.apache.rocketmq.broker.client.net.Broker2Client;
import org.apache.rocketmq.broker.transaction.TransactionCheckSender;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.action.Action;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.utils.NetworkUtil;
import org.apache.rocketmq.proxy.auth.ProxyAuthenticationMetadataProvider;
import org.apache.rocketmq.proxy.auth.ProxyAuthorizationMetadataProvider;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcClientSettingsManager;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.apache.rocketmq.proxy.processor.channel.ChannelProtocolType;
import org.apache.rocketmq.proxy.processor.channel.RemoteChannel;
import org.apache.rocketmq.proxy.remoting.channel.RemotingChannel;
import org.apache.rocketmq.proxy.remoting.pipeline.AuthenticationPipeline;
import org.apache.rocketmq.proxy.service.channel.SimpleChannelHandlerContext;
import org.apache.rocketmq.proxy.service.client.ClusterConsumerManager;
import org.apache.rocketmq.proxy.service.client.ProxyClientRemotingProcessor;
import org.apache.rocketmq.proxy.service.metadata.MetadataService;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayResult;
import org.apache.rocketmq.proxy.service.relay.ProxyRelayService;
import org.apache.rocketmq.proxy.service.relay.RelayData;
import org.apache.rocketmq.proxy.service.transaction.TransactionData;
import org.apache.rocketmq.remoting.RemotingServer;
import org.apache.rocketmq.remoting.exception.RemotingCommandException;
import org.apache.rocketmq.remoting.netty.AttributeKeys;
import org.apache.rocketmq.remoting.protocol.LanguageCode;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.header.CheckTransactionStateRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.NotifyUnsubscribeLiteRequestHeader;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ProxyClientRemotingProcessorTest {
    @Mock
    private ProducerManager producerManager;
    @Mock
    private GrpcClientSettingsManager grpcClientSettingsManager;
    @Mock
    private ProxyRelayService proxyRelayService;

    @Test
    public void remotingWrapperUsesPrincipalAuthenticatedOnTransport() throws Exception {
        AuthConfig config = new AuthConfig();
        config.setConfigName("proxy-remoting-check-principal");
        config.setAuthenticationEnabled(true);
        config.setAuthenticationMetadataProvider(ProxyAuthenticationMetadataProvider.class.getName());
        MessagingProcessor processor = mock(MessagingProcessor.class);
        MetadataService metadata = mock(MetadataService.class);
        when(processor.getMetadataService()).thenReturn(metadata);
        User publisher = User.of("publisher", "test-only");
        when(metadata.getUser(null, "publisher")).thenReturn(CompletableFuture.completedFuture(publisher));
        EmbeddedChannel transport = new EmbeddedChannel() {
            @Override
            protected InetSocketAddress remoteAddress0() {
                return new InetSocketAddress("127.0.0.1", 8889);
            }

            @Override
            protected InetSocketAddress localAddress0() {
                return new InetSocketAddress("127.0.0.1", 10911);
            }
        };
        RemotingCommand heartbeat = RemotingCommand.createRequestCommand(RequestCode.HEART_BEAT, null);
        heartbeat.addExtField(SessionCredentials.ACCESS_KEY, "publisher");
        byte[] content = AclUtils.combineRequestContent(heartbeat, new TreeMap<>(heartbeat.getExtFields()));
        heartbeat.addExtField(SessionCredentials.SIGNATURE, AclSigner.calSignature(content, publisher.getPassword()));
        new AuthenticationPipeline(config, processor).execute(new SimpleChannelHandlerContext(transport), heartbeat, ProxyContext.create());
        RemotingChannel channel = new RemotingChannel(null, proxyRelayService, transport, "client", Collections.emptySet());
        assertEquals("publisher", channel.transactionCheckPrincipal());
        transport.finishAndReleaseAll();
    }

    @Test
    public void localBrokerDeliversCheckToAuthorizedGrpcStream() throws Exception {
        AuthConfig config = new AuthConfig();
        config.setConfigName("local-grpc-transaction-check");
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthenticationMetadataProvider(ProxyAuthenticationMetadataProvider.class.getName());
        config.setAuthorizationMetadataProvider(ProxyAuthorizationMetadataProvider.class.getName());
        MetadataService metadata = mock(MetadataService.class);
        User user = User.of("publisher");
        when(metadata.getUser(null, "publisher")).thenReturn(CompletableFuture.completedFuture(user));
        when(metadata.getAcl(any(), any())).thenReturn(CompletableFuture.completedFuture(Acl.of(user,
            Collections.singletonList(Resource.ofTopic("topic")), Collections.singletonList(Action.PUB),
            Environment.of("127.0.0.1"), Decision.ALLOW)));
        AuthorizationFactory.getEvaluator(config, () -> metadata);
        BrokerController broker = mock(BrokerController.class);
        RemotingServer server = mock(RemotingServer.class);
        ProducerManager manager = new ProducerManager();
        when(broker.getProducerManager()).thenReturn(manager);
        when(broker.getAuthConfig()).thenReturn(config);
        when(broker.getBroker2Client()).thenReturn(new Broker2Client(broker));
        when(broker.getRemotingServer()).thenReturn(server);
        GrpcClientChannel grpc = new GrpcClientChannel(proxyRelayService, grpcClientSettingsManager, null,
            ProxyContext.create().setRemoteAddress("127.0.0.1:8888").setLocalAddress("127.0.0.1:10911"), "client");
        ServerCallStreamObserver<TelemetryCommand> observer = mock(ServerCallStreamObserver.class);
        grpc.setClientObserver(observer, "publisher", null, new Object());
        manager.registerProducer("group", new ClientChannelInfo(grpc, "client", LanguageCode.JAVA, 0));
        when(proxyRelayService.processCheckTransactionState(any(), any(), any(), any())).thenReturn(new RelayData<>(
            new TransactionData("broker", "topic", 0, 0, "id", System.currentTimeMillis(), 3000), new CompletableFuture<>()));
        doAnswer(call -> grpc.writeAndFlush(call.getArgument(1)))
            .when(server).invokeOneway(eq(grpc), any(), anyLong());
        RemotingCommand request = transactionCheck();
        assertTrue(TransactionCheckSender.send(broker, "group",
            request.decodeCommandCustomHeader(CheckTransactionStateRequestHeader.class),
            MessageDecoder.decode(ByteBuffer.wrap(request.getBody()))));
        verify(observer).onNext(any());
    }

    @Test
    public void missingAuthConfigUsesLegacyChannelSelection() throws Exception {
        Channel channel = mock(Channel.class);
        when(producerManager.getAvailableChannel("group")).thenReturn(channel);
        RemotingCommand request = transactionCheck();
        new ProxyClientRemotingProcessor(producerManager, null, null, null, null)
            .processRequest(new MockChannelHandlerContext(null), request);
        verify(channel).writeAndFlush(request);
    }

    @Test
    public void whitelistedCheckStillRequiresIdentityExecutorAndResolvedConfig() throws Exception {
        AuthConfig config = new AuthConfig();
        config.setConfigName("proxy-transaction-whitelist");
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthorizationWhitelist(String.valueOf(RequestCode.CHECK_TRANSACTION_STATE));
        config.setAuthenticationMetadataProvider(ProxyAuthenticationMetadataProvider.class.getName());
        config.setAuthorizationMetadataProvider(ProxyAuthorizationMetadataProvider.class.getName());
        MetadataService metadata = mock(MetadataService.class);
        ProducerManager manager = new ProducerManager();
        ProxyClientRemotingProcessor processor = new ProxyClientRemotingProcessor(manager, null,
            config, metadata, Runnable::run);
        EmbeddedChannel channel = new EmbeddedChannel();
        manager.registerProducer("group", new ClientChannelInfo(channel, "client", LanguageCode.JAVA, 0));
        MockChannelHandlerContext ctx = new MockChannelHandlerContext(null);
        processor.processRequest(ctx, transactionCheck());
        assertNull(channel.readOutbound());
        channel.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL)
            .set(new AttributeKeys.AuthenticatedPrincipal("publisher", config.getConfigName()));
        new ProxyClientRemotingProcessor(manager, null, config, metadata, null)
            .processRequest(ctx, transactionCheck());
        assertNull(channel.readOutbound());
        new ProxyClientRemotingProcessor(manager, null, config, metadata, Runnable::run) {
            @Override
            protected AuthConfig prepareTransactionCheck(Channel candidate, DefaultAuthorizationContext context) {
                return null;
            }
        }.processRequest(ctx, transactionCheck());
        assertNull(channel.readOutbound());
        RemotingCommand request = transactionCheck();
        processor.processRequest(ctx, request);
        assertSame(request, channel.readOutbound());
        verify(metadata, never()).getUser(any(), anyString());
        verify(metadata, never()).getAcl(any(), any());
        channel.finishAndReleaseAll();
    }

    @Test
    public void notifyUnsubscribeLiteOnlyTargetsUniqueLocalClient() throws Exception {
        ClusterConsumerManager consumers = mock(ClusterConsumerManager.class);
        ConsumerGroupInfo group = new ConsumerGroupInfo("group");
        when(consumers.getConsumerGroupInfo("group")).thenReturn(group);
        ProxyClientRemotingProcessor processor = new ProxyClientRemotingProcessor(producerManager, consumers,
            null, null, null);
        NotifyUnsubscribeLiteRequestHeader header = new NotifyUnsubscribeLiteRequestHeader();
        header.setClientId("client");
        header.setConsumerGroup("group");
        header.setLiteTopic("lite");
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.NOTIFY_UNSUBSCRIBE_LITE, header);
        request.makeCustomHeaderToNet();
        RemoteChannel remote = spy(new RemoteChannel("peer", "127.0.0.1:1000", "127.0.0.1:10911",
            ChannelProtocolType.GRPC_V2, null));
        group.getChannelInfoTable().put(remote, new ClientChannelInfo(remote, "client", LanguageCode.JAVA, 0));
        processor.processRequest(null, request);
        Channel local = mock(Channel.class);
        group.getChannelInfoTable().put(local, new ClientChannelInfo(local, "client", LanguageCode.JAVA, 0));
        processor.processRequest(null, request);
        verify(local).writeAndFlush(request);
        Channel second = mock(Channel.class);
        group.getChannelInfoTable().put(second, new ClientChannelInfo(second, "client", LanguageCode.JAVA, 0));
        processor.processRequest(null, request);
        verify(local, times(1)).writeAndFlush(request);
        verify(second, never()).writeAndFlush(any());
        verify(remote, never()).writeAndFlush(any());
    }

    @Test
    public void strictChecksReauthorizeCurrentProducerAndDoNotFollowStreamReplacement() throws Exception {
        AuthConfig config = new AuthConfig();
        config.setConfigName("proxy-transaction-check");
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthenticationMetadataProvider(ProxyAuthenticationMetadataProvider.class.getName());
        config.setAuthorizationMetadataProvider(ProxyAuthorizationMetadataProvider.class.getName());
        ProducerManager manager = new ProducerManager();
        MetadataService metadata = mock(MetadataService.class);
        ProxyClientRemotingProcessor processor = new ProxyClientRemotingProcessor(manager, null,
            config, metadata, Runnable::run);
        GrpcClientChannel grpc = new GrpcClientChannel(proxyRelayService, grpcClientSettingsManager, null,
            ProxyContext.create().setRemoteAddress("127.0.0.1:8888").setLocalAddress("127.0.0.1:10911"), "client");
        ServerCallStreamObserver<TelemetryCommand> first = mock(ServerCallStreamObserver.class);
        ServerCallStreamObserver<TelemetryCommand> next = mock(ServerCallStreamObserver.class);
        grpc.setClientObserver(first, "publisher", null, new Object());
        manager.registerProducer("group", new ClientChannelInfo(grpc, "client", LanguageCode.JAVA, 0));
        Channel parent = mock(Channel.class);
        when(parent.id()).thenReturn(DefaultChannelId.newInstance());
        when(parent.isActive()).thenReturn(true);
        when(parent.isWritable()).thenReturn(true);
        when(parent.remoteAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 8889));
        when(parent.localAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 10911));
        DefaultAttributeMap attributes = new DefaultAttributeMap();
        when(parent.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL))
            .thenReturn(attributes.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL));
        attributes.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL)
            .set(new AttributeKeys.AuthenticatedPrincipal("subscriber", config.getConfigName()));
        RemotingChannel remoting = new RemotingChannel(null, proxyRelayService, parent, "client", Collections.emptySet());
        manager.registerProducer("group", new ClientChannelInfo(remoting, "client", LanguageCode.JAVA, 0));
        when(proxyRelayService.processCheckTransactionState(any(), any(), any(), any())).thenReturn(new RelayData<>(
            new TransactionData("broker", "topic", 0, 0, "id", System.currentTimeMillis(), 3000),
            new CompletableFuture<>()));
        when(metadata.getUser(any(), anyString())).thenAnswer(call ->
            CompletableFuture.completedFuture(User.of(call.getArgument(1))));
        AtomicReference<Action> action = new AtomicReference<>(Action.PUB);
        AtomicReference<Runnable> beforeDecision = new AtomicReference<>();
        when(metadata.getAcl(any(), any())).thenAnswer(call -> {
            User user = call.getArgument(1);
            boolean publisher = "publisher".equals(user.getUsername());
            Runnable change = publisher ? beforeDecision.getAndSet(null) : null;
            if (change != null) {
                change.run();
            }
            return CompletableFuture.completedFuture(Acl.of(user, Collections.singletonList(Resource.ofTopic("topic")),
                Collections.singletonList(publisher ? action.get() : Action.SUB), Environment.of("127.0.0.1"), Decision.ALLOW));
        });

        processor.processRequest(new MockChannelHandlerContext(null), transactionCheck());
        verify(first).onNext(any());
        action.set(Action.SUB);
        processor.processRequest(new MockChannelHandlerContext(null), transactionCheck());
        action.set(Action.PUB);
        beforeDecision.set(() -> grpc.setClientObserver(next, "publisher", null, new Object()));
        processor.processRequest(new MockChannelHandlerContext(null), transactionCheck());
        verify(first).onNext(any());
        verify(next, never()).onNext(any());
        processor.processRequest(new MockChannelHandlerContext(null), transactionCheck());
        verify(next).onNext(any());
        verify(metadata, atLeastOnce()).getUser(any(), eq("subscriber"));
        verify(parent, never()).writeAndFlush(any());
    }

    @Test
    public void testTransactionCheck() throws Exception {
        // Temporarily skip this test on the Mac system as it is flaky
        if (MixAll.isMac()) {
            return;
        }
        CompletableFuture<ProxyRelayResult<Void>> proxyRelayResultFuture = new CompletableFuture<>();
        when(proxyRelayService.processCheckTransactionState(any(), any(), any(), any()))
            .thenReturn(new RelayData<>(
                new TransactionData("brokerName", "topic", 0, 0, "id", System.currentTimeMillis(), 3000),
                proxyRelayResultFuture));

        GrpcClientChannel grpcClientChannel = new GrpcClientChannel(proxyRelayService, grpcClientSettingsManager, null,
            ProxyContext.create().setRemoteAddress("127.0.0.1:8888").setLocalAddress("127.0.0.1:10911"), "clientId");
        when(producerManager.getAvailableChannel(anyString()))
            .thenReturn(grpcClientChannel);

        ProxyClientRemotingProcessor processor = new ProxyClientRemotingProcessor(producerManager, null,
            new AuthConfig(), null, Runnable::run);
        RemotingCommand command = transactionCheck();

        processor.processRequest(new MockChannelHandlerContext(null), command);

        ServerCallStreamObserver<TelemetryCommand> observer = mock(ServerCallStreamObserver.class);
        grpcClientChannel.setClientObserver(observer);

        processor.processRequest(new MockChannelHandlerContext(null), command);
        verify(observer, times(1)).onNext(any());

        // throw exception to test clear observer
        doThrow(new StatusRuntimeException(Status.CANCELLED)).when(observer).onNext(any());

        ExecutorService executorService = Executors.newCachedThreadPool();
        AtomicInteger count = new AtomicInteger();
        for (int i = 0; i < 100; i++) {
            executorService.submit(() -> {
                try {
                    processor.processRequest(new MockChannelHandlerContext(null), command);
                    count.incrementAndGet();
                } catch (RemotingCommandException ignored) {
                }
            });
        }
        await().atMost(Duration.ofSeconds(3)).until(() -> count.get() == 100);
        verify(observer, times(2)).onNext(any());
    }

    private RemotingCommand transactionCheck() throws Exception {
        CheckTransactionStateRequestHeader requestHeader = new CheckTransactionStateRequestHeader();
        requestHeader.setTopic("topic");
        requestHeader.setTranStateTableOffset(0L);
        requestHeader.setCommitLogOffset(100L);
        RemotingCommand command = RemotingCommand.createRequestCommand(RequestCode.CHECK_TRANSACTION_STATE, requestHeader);
        command.makeCustomHeaderToNet();
        MessageExt message = new MessageExt();
        message.setQueueId(0);
        message.setFlag(12);
        message.setQueueOffset(0L);
        message.setCommitLogOffset(100L);
        message.setSysFlag(0);
        message.setBornTimestamp(System.currentTimeMillis());
        message.setBornHost(new InetSocketAddress("127.0.0.1", 10));
        message.setStoreTimestamp(System.currentTimeMillis());
        message.setStoreHost(new InetSocketAddress("127.0.0.1", 11));
        message.setBody("body".getBytes());
        message.setTopic("topic");
        MessageAccessor.putProperty(message, MessageConst.PROPERTY_PRODUCER_GROUP, "group");
        command.setBody(MessageDecoder.encode(message, false));
        return command;
    }

    protected static class MockChannelHandlerContext extends SimpleChannelHandlerContext {

        public MockChannelHandlerContext(Channel channel) {
            super(channel);
        }

        @Override
        public Channel channel() {
            Channel channel = mock(Channel.class);
            when(channel.remoteAddress()).thenReturn(NetworkUtil.string2SocketAddress("127.0.0.1:10911"));
            return channel;
        }
    }
}
