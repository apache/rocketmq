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
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.apache.rocketmq.proxy.remoting.protocol.http2proxy;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.FixedLengthFrameDecoder;
import io.netty.handler.codec.haproxy.HAProxyMessageDecoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import java.io.DataInputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.remoting.protocol.ProtocolNegotiationHandler;
import org.apache.rocketmq.remoting.common.TlsMode;
import org.apache.rocketmq.remoting.netty.TlsSystemConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class Http2ProxyConnectTest {
    private static final byte[] PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private final NioEventLoopGroup group = new NioEventLoopGroup(1);
    private Channel server;
    private int previousPort;

    @Before
    public void setUp() throws Exception {
        ConfigurationManager.initConfig();
        previousPort = ConfigurationManager.getProxyConfig().getGrpcServerPort();
    }

    @After
    public void tearDown() throws Exception {
        if (server != null) {
            server.close().sync();
        }
        group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        ConfigurationManager.getProxyConfig().setGrpcServerPort(previousPort);
    }

    private Socket connectThroughProxy(int port) throws Exception {
        return connectThroughProxy(port, TlsMode.DISABLED);
    }

    private Socket connectThroughProxy(int port, TlsMode backendTlsMode) throws Exception {
        ConfigurationManager.getProxyConfig().setGrpcServerPort(port);
        TlsMode mode = TlsSystemConfig.tlsMode;
        Http2ProtocolProxyHandler handler;
        try {
            TlsSystemConfig.tlsMode = backendTlsMode;
            handler = new Http2ProtocolProxyHandler();
        } finally {
            TlsSystemConfig.tlsMode = mode;
        }
        server = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
            .childHandler(new ChannelInitializer<Channel>() {
                @Override
                protected void initChannel(Channel ch) {
                    ch.pipeline().addLast(new ProtocolNegotiationHandler(handler));
                }
            }).bind("127.0.0.1", 0).sync().channel();
        Socket client = new Socket();
        client.connect(server.localAddress(), 5000);
        client.setSoTimeout(5000);
        return client;
    }

    @Test
    public void forwardsPrefaceAfterProxyHeaderOnSameEventLoop() throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             Socket client = connectThroughProxy(listener.getLocalPort())) {
            listener.setSoTimeout(5000);
            client.getOutputStream().write(PREFACE, 0, 4);
            client.getOutputStream().write(PREFACE, 4, PREFACE.length - 4);
            try (Socket backend = listener.accept()) {
                backend.setSoTimeout(5000);
                DataInputStream input = new DataInputStream(backend.getInputStream());
                readProxyHeader(input);
                byte[] received = new byte[PREFACE.length];
                input.readFully(received);
                assertArrayEquals(PREFACE, received);

                backend.getOutputStream().write(42);
                assertEquals(42, client.getInputStream().read());
            }
        }
    }

    @Test
    public void sendsCleartextProxyHeaderBeforeBackendTlsHandshake() throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             Socket client = connectThroughProxy(listener.getLocalPort(), TlsMode.PERMISSIVE)) {
            listener.setSoTimeout(5000);
            client.getOutputStream().write(PREFACE);
            try (Socket backend = listener.accept()) {
                backend.setSoTimeout(5000);
                DataInputStream input = new DataInputStream(backend.getInputStream());
                readProxyHeader(input);
                assertEquals(22, input.readUnsignedByte()); // TLS handshake record
                input.readUnsignedShort(); // legacy record version
                input.readUnsignedShort(); // record length
                assertEquals(1, input.readUnsignedByte()); // ClientHello
            }
        }
    }

    @Test
    public void sendsCloseNotifyWhenFrontendClosesAfterForwarding() throws Exception {
        SslContext context;
        try (InputStream cert = getClass().getResourceAsStream("/certs/server.pem");
             InputStream key = getClass().getResourceAsStream("/certs/server.key")) {
            context = SslContextBuilder.forServer(cert, key).build();
        }
        CompletableFuture<SslHandler> backend = new CompletableFuture<>();
        Channel listener = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
            .childHandler(new ChannelInitializer<Channel>() {
                @Override
                protected void initChannel(Channel ch) {
                    SslHandler tls = context.newHandler(ch.alloc());
                    ch.pipeline().addLast(new HAProxyMessageDecoder(), tls, new FixedLengthFrameDecoder(PREFACE.length),
                        new SimpleChannelInboundHandler<ByteBuf>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
                                backend.complete(tls);
                            }
                        });
                }
            }).bind("127.0.0.1", 0).sync().channel();
        try {
            int port = ((InetSocketAddress) listener.localAddress()).getPort();
            SslHandler tls;
            try (Socket client = connectThroughProxy(port, TlsMode.PERMISSIVE)) {
                client.getOutputStream().write(PREFACE);
                tls = backend.get(5, TimeUnit.SECONDS);
            }
            // A forced TCP close also produces EOF. Require an actual TLS close_notify from the proxy.
            tls.sslCloseFuture().get(5, TimeUnit.SECONDS);
        } finally {
            listener.close().sync();
        }
    }

    private void readProxyHeader(DataInputStream input) throws Exception {
        byte[] signature = new byte[12];
        input.readFully(signature);
        assertArrayEquals(new byte[] {13, 10, 13, 10, 0, 13, 10, 81, 85, 73, 84, 10}, signature);
        assertEquals(0x21, input.readUnsignedByte());
        assertEquals(0x11, input.readUnsignedByte());
        input.readFully(new byte[input.readUnsignedShort()]);
    }

    @Test
    public void closesFrontendWhenBackendConnectFails() throws Exception {
        // Reserve a local port without listening on it.
        try (Socket reserved = new Socket()) {
            reserved.bind(new InetSocketAddress("127.0.0.1", 0));
            try (Socket client = connectThroughProxy(reserved.getLocalPort())) {
                client.getOutputStream().write(PREFACE);
                assertEquals(-1, client.getInputStream().read());
            }
        }
    }
}
