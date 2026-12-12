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

package org.apache.rocketmq.proxy.grpc;

import com.google.protobuf.StringValue;
import io.grpc.Attributes;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.buffer.ByteBufUtil;
import io.grpc.netty.shaded.io.netty.buffer.Unpooled;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInboundHandlerAdapter;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.MultithreadEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel;
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.rocketmq.common.constant.HAProxyConstants;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.config.InitConfigTest;
import org.apache.rocketmq.proxy.config.ProxyConfig;
import org.apache.rocketmq.proxy.grpc.constant.AttributeKeys;
import org.apache.rocketmq.proxy.service.cert.TlsCertificateManager;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class GrpcServerTest extends InitConfigTest {
    private final ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(2);
    private final TlsCertificateManager certificates = mock(TlsCertificateManager.class);
    private static final MethodDescriptor<StringValue, StringValue> METHOD =
        MethodDescriptor.<StringValue, StringValue>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName("test.Echo/Ping")
            .setRequestMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
            .build();

    @Before
    public void configure() {
        ProxyConfig config = ConfigurationManager.getProxyConfig();
        config.setEnableGrpcEpoll(false);
        config.setTlsTestModeEnable(true);
        config.setGrpcBossLoopNum(2);
        config.setGrpcWorkerLoopNum(3);
    }

    @After
    public void cleanup() {
        executor.shutdownNow();
    }

    @Test
    public void testDefaultOwnedGroupsTerminate() throws Exception {
        checkOwnedGroups(GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates), 2, 3);
    }

    @Test
    public void testExplicitOwnedGroupCounts() throws Exception {
        checkOwnedGroups(GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates, 1, 1), 1, 1);
    }

    @Test
    public void testEpollOwnedGroupsTerminate() throws Exception {
        Assume.assumeTrue(Epoll.isAvailable());
        ConfigurationManager.getProxyConfig().setEnableGrpcEpoll(true);
        checkOwnedGroups(GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates, 1, 1), 1, 1);
    }

    @Test
    public void testWildcardBindAddress() throws Exception {
        GrpcServer server = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates, 1, 1)
            .addService(service()).build();
        try {
            server.start();
            Server delegate = (Server) field(server, "server");
            InetSocketAddress address = (InetSocketAddress) delegate.getListenSockets().get(0);
            assertThat(address.getAddress().isAnyLocalAddress()).isTrue();
            ping(server);
        } finally {
            server.shutdown();
        }
        assertTerminated((EventLoopGroup) field(server, "ownedBossGroup"),
            (EventLoopGroup) field(server, "ownedWorkerGroup"));
    }

    @Test
    public void testExplicitIpv4BindAddress() throws Exception {
        checkBindAddress("127.0.0.1");
    }

    @Test
    public void testExplicitIpv4BindAddressWithEpoll() throws Exception {
        Assume.assumeTrue(Epoll.isAvailable());
        ConfigurationManager.getProxyConfig().setEnableGrpcEpoll(true);
        checkBindAddress("127.0.0.1");
    }

    @Test
    public void testExplicitIpv6BindAddress() throws Exception {
        assumeIpv6Available();
        checkBindAddress("::1");
    }

    @Test
    public void testExplicitIpv6BindAddressWithEpoll() throws Exception {
        Assume.assumeTrue(Epoll.isAvailable());
        assumeIpv6Available();
        ConfigurationManager.getProxyConfig().setEnableGrpcEpoll(true);
        checkBindAddress("::1");
    }

    private void assumeIpv6Available() {
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress("::1", 0));
        } catch (IOException e) {
            Assume.assumeNoException(e);
        }
    }

    private void checkBindAddress(String host) throws Exception {
        GrpcServer server = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(host, 0), certificates, 1, 1)
            .addService(service()).build();
        try {
            server.start();
            Server delegate = (Server) field(server, "server");
            assertThat(delegate.getListenSockets()).hasSize(1);
            InetSocketAddress listening = (InetSocketAddress) delegate.getListenSockets().get(0);
            assertThat(listening.getAddress()).isEqualTo(InetAddress.getByName(host));
            ping(server, host);
            // A listener on one loopback address must not accept traffic on another address.
            String otherAddress = host.equals("::1") ? "127.0.0.1" : "127.0.0.2";
            try (Socket socket = new Socket()) {
                assertThatThrownBy(() -> socket.connect(new InetSocketAddress(otherAddress, port(server)), 1000))
                    .isInstanceOf(IOException.class);
            }
        } finally {
            server.shutdown();
        }
        assertTerminated((EventLoopGroup) field(server, "ownedBossGroup"),
            (EventLoopGroup) field(server, "ownedWorkerGroup"));
    }

    @Test
    public void testExplicitAddressUsesConfiguredGroups() throws Exception {
        checkOwnedGroups(GrpcServerBuilder.newBuilder(executor, new InetSocketAddress("127.0.0.1", 0), certificates), 2, 3);
    }

    private void checkOwnedGroups(GrpcServerBuilder builder, int bossThreads, int workerThreads) throws Exception {
        GrpcServer server = builder.addService(service()).build();
        MultithreadEventLoopGroup boss = (MultithreadEventLoopGroup) field(server, "ownedBossGroup");
        MultithreadEventLoopGroup worker = (MultithreadEventLoopGroup) field(server, "ownedWorkerGroup");
        try {
            assertThat(boss.executorCount()).isEqualTo(bossThreads);
            assertThat(worker.executorCount()).isEqualTo(workerThreads);
            server.start();
            ping(server);
        } finally {
            server.shutdown();
        }
        assertTerminated(boss, worker);
        verify(certificates).unregisterReloadListener(server.tlsReloadHandler);
    }

    @Test
    public void testBorrowedGroupsSurviveShutdownAndBindFailure() throws Exception {
        EventLoopGroup boss = new NioEventLoopGroup(1);
        EventLoopGroup worker = new NioEventLoopGroup(1);
        GrpcServer first = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress("127.0.0.1", 0), certificates, boss, worker)
            .addService(service()).build();
        GrpcServer second = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates, boss, worker)
            .addService(service()).build();
        GrpcServer failed = null;
        try {
            first.start();
            second.start();
            ping(first);
            ping(second);
            first.shutdown();
            ping(second);
            assertThat(boss.isShuttingDown()).isFalse();
            assertThat(worker.isShuttingDown()).isFalse();

            failed = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(port(second)), certificates, boss, worker).build();
            assertThatThrownBy(failed::start).isInstanceOf(IOException.class);
            ping(second);
            assertThat(boss.isShuttingDown()).isFalse();
            assertThat(worker.isShuttingDown()).isFalse();
        } finally {
            first.shutdown();
            second.shutdown();
            if (failed != null) {
                failed.shutdown();
            }
            boss.shutdownGracefully();
            worker.shutdownGracefully();
        }
        assertTerminated(boss, worker);
    }

    @Test
    public void testOwnedGroupsTerminateAfterBindFailure() throws Exception {
        GrpcServer running = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(0), certificates, 1, 1).build();
        GrpcServer failed = null;
        try {
            running.start();
            failed = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress(port(running)), certificates, 1, 1).build();
            assertThatThrownBy(failed::start).isInstanceOf(IOException.class);
            assertTerminated((EventLoopGroup) field(failed, "ownedBossGroup"),
                (EventLoopGroup) field(failed, "ownedWorkerGroup"));
        } finally {
            running.shutdown();
            if (failed != null) {
                failed.shutdown();
            }
        }
    }

    @Test
    public void testShutdownTimeoutReleasesOwnedGroups() throws Exception {
        Server delegate = mock(Server.class);
        EventLoopGroup boss = mock(EventLoopGroup.class);
        EventLoopGroup worker = mock(EventLoopGroup.class);
        when(delegate.shutdown()).thenReturn(delegate);
        when(delegate.shutdownNow()).thenReturn(delegate);
        when(delegate.awaitTermination(1, TimeUnit.SECONDS)).thenReturn(false, true);
        new GrpcServer(delegate, 1, TimeUnit.SECONDS, certificates, boss, worker).shutdown();
        verify(delegate).shutdownNow();
        verify(boss).shutdownGracefully();
        verify(worker).shutdownGracefully();
    }

    @Test
    public void testInterruptedShutdownReleasesOwnedGroups() throws Exception {
        Server delegate = mock(Server.class);
        EventLoopGroup boss = mock(EventLoopGroup.class);
        EventLoopGroup worker = mock(EventLoopGroup.class);
        when(delegate.shutdown()).thenReturn(delegate);
        when(delegate.awaitTermination(1, TimeUnit.SECONDS)).thenThrow(new InterruptedException());
        try {
            new GrpcServer(delegate, 1, TimeUnit.SECONDS, certificates, boss, worker).shutdown();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            verify(delegate).shutdownNow();
            verify(boss).shutdownGracefully();
            verify(worker).shutdownGracefully();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testProxyV1BeforePlaintextRpc() throws Exception {
        byte[] header = "PROXY TCP4 192.0.2.1 198.51.100.2 1234 443\r\n".getBytes(StandardCharsets.US_ASCII);
        checkProxyHeader(header, false);
    }

    @Test
    public void testProxyV2BeforeTlsRpc() throws Exception {
        // TCP4, source/destination addresses and ports, followed by an ASCII TLV.
        byte[] header = ByteBufUtil.decodeHexDump("0d0a0d0a000d0a515549540a21110012"
            + "c0000201c633640204d201bb" + "e10003616263");
        checkProxyHeader(header, true);
    }

    private void checkProxyHeader(byte[] header, boolean tls) throws Exception {
        AtomicReference<Attributes> attributes = new AtomicReference<>();
        ServerInterceptor capture = new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata metadata,
                ServerCallHandler<Q, R> next) {
                attributes.set(call.getAttributes());
                return next.startCall(call, metadata);
            }
        };
        GrpcServer server = GrpcServerBuilder.newBuilder(executor, new InetSocketAddress("127.0.0.1", 0), certificates, 1, 1)
            .addService(ServerInterceptors.intercept(service(), capture)).build();
        EventLoopGroup group = new NioEventLoopGroup(1);
        try {
            server.start();
            NettyChannelBuilder client = NettyChannelBuilder.forAddress("127.0.0.1", port(server))
                .eventLoopGroup(group).channelFactory(() -> {
                    NioSocketChannel socket = new NioSocketChannel();
                    socket.pipeline().addFirst(new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelActive(ChannelHandlerContext ctx) throws Exception {
                            ctx.writeAndFlush(Unpooled.wrappedBuffer(header));
                            ctx.fireChannelActive();
                        }
                    });
                    return socket;
                });
            if (tls) {
                client.sslContext(GrpcSslContexts.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).build());
            } else {
                client.usePlaintext();
            }
            ping(client);
            Attributes received = attributes.get();
            assertThat(received.get(AttributeKeys.PROXY_PROTOCOL_ADDR)).isEqualTo("192.0.2.1");
            assertThat(received.get(AttributeKeys.PROXY_PROTOCOL_PORT)).isEqualTo("1234");
            assertThat(received.get(AttributeKeys.PROXY_PROTOCOL_SERVER_ADDR)).isEqualTo("198.51.100.2");
            assertThat(received.get(AttributeKeys.PROXY_PROTOCOL_SERVER_PORT)).isEqualTo("443");
            assertThat(received.get(AttributeKeys.valueOf(HAProxyConstants.PROXY_PROTOCOL_TLV_PREFIX + "e1")))
                .isEqualTo(tls ? "abc" : null);
        } finally {
            server.shutdown();
            group.shutdownGracefully().syncUninterruptibly();
        }
    }

    private ServerServiceDefinition service() {
        return ServerServiceDefinition.builder("test.Echo")
            .addMethod(METHOD, ServerCalls.asyncUnaryCall((request, response) -> {
                response.onNext(request);
                response.onCompleted();
            })).build();
    }

    private int port(GrpcServer server) throws Exception {
        return ((Server) field(server, "server")).getPort();
    }

    private void ping(GrpcServer server) throws Exception {
        ping(server, "127.0.0.1");
    }

    private void ping(GrpcServer server, String host) throws Exception {
        ping(NettyChannelBuilder.forAddress(host, port(server)).usePlaintext());
    }

    private void ping(NettyChannelBuilder builder) throws Exception {
        ManagedChannel channel = builder.build();
        try {
            assertThat(ClientCalls.blockingUnaryCall(channel, METHOD,
                CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS), StringValue.of("ping")))
                .isEqualTo(StringValue.of("ping"));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private void assertTerminated(EventLoopGroup boss, EventLoopGroup worker) {
        assertThat(boss.terminationFuture().awaitUninterruptibly(10, TimeUnit.SECONDS)).isTrue();
        assertThat(worker.terminationFuture().awaitUninterruptibly(10, TimeUnit.SECONDS)).isTrue();
    }

    private Object field(GrpcServer server, String name) throws Exception {
        Field field = GrpcServer.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(server);
    }
}
