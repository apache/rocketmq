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

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.function.Supplier;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;

public class Http2ProxyFrontendHandler extends ChannelInboundHandlerAdapter {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.ROCKETMQ_REMOTING_NAME);

    public static final String HANDLER_NAME = "SslHandler";

    // As we use inboundChannel.eventLoop() when building the Bootstrap this does not need to be volatile as
    // the outboundChannel will use the same EventLoop (and therefore Thread) as the inboundChannel.
    private final Channel outboundChannel;
    private Supplier<SslHandler> sslHandlerFactory;
    private Queue<Object> pendingReads;
    private ChannelFuture connect;

    public Http2ProxyFrontendHandler(final Channel outboundChannel, final SslHandler sslHandler) {
        this.outboundChannel = outboundChannel;
        this.sslHandlerFactory = sslHandler == null ? null : () -> sslHandler;
    }

    Http2ProxyFrontendHandler(ChannelFuture connect, Supplier<SslHandler> sslHandlerFactory) {
        this.outboundChannel = connect.channel();
        this.sslHandlerFactory = sslHandlerFactory;
        this.connect = connect;
        this.pendingReads = new ArrayDeque<>();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        if (connect == null) {
            return;
        }
        boolean autoRead = ctx.channel().config().isAutoRead();
        ctx.channel().config().setAutoRead(false);
        connect.addListener((ChannelFutureListener) future -> onBackendConnectComplete(ctx, future, autoRead));
    }

    private void onBackendConnectComplete(ChannelHandlerContext ctx, ChannelFuture future, boolean autoRead) {
        connect = null;
        if (ctx.isRemoved() || !ctx.channel().isActive() || !future.isSuccess()) {
            if (!future.isSuccess() && ctx.channel().isActive()) {
                log.warn("Failed to connect to the HTTP/2 backend", future.cause());
            }
            outboundChannel.close();
            ctx.close();
            return;
        }
        Object msg;
        while ((msg = pendingReads.poll()) != null) {
            writeToBackend(ctx, msg);
        }
        pendingReads = null;
        if (autoRead) {
            ctx.channel().config().setAutoRead(true);
        }
    }

    @Override
    public void channelRead(final ChannelHandlerContext ctx, Object msg) {
        if (pendingReads != null) {
            pendingReads.add(msg);
            return;
        }
        writeToBackend(ctx, msg);
    }

    private void writeToBackend(ChannelHandlerContext ctx, Object msg) {
        if (outboundChannel.isActive()) {
            if (sslHandlerFactory != null) {
                try {
                    if (outboundChannel.pipeline().get(HANDLER_NAME) == null) {
                        outboundChannel.pipeline().addBefore(Http2ProxyBackendHandler.HANDLER_NAME, HANDLER_NAME,
                            sslHandlerFactory.get());
                    }
                    sslHandlerFactory = null;
                } catch (Exception e) {
                    ReferenceCountUtil.release(msg);
                    log.error("Failed to initialize HTTP/2 backend TLS", e);
                    outboundChannel.close();
                    ctx.close();
                    return;
                }
            }

            outboundChannel.writeAndFlush(msg).addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    // was able to flush out data, start to read the next chunk
                    ctx.channel().read();
                } else {
                    future.channel().close();
                }
            });
        } else {
            ReferenceCountUtil.release(msg);
            ctx.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (pendingReads != null) {
            outboundChannel.close();
        } else if (outboundChannel != null) {
            closeOnFlush(outboundChannel);
        }
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        if (pendingReads != null) {
            Object msg;
            while ((msg = pendingReads.poll()) != null) {
                ReferenceCountUtil.release(msg);
            }
            outboundChannel.close();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Http2ProxyFrontendHandler#exceptionCaught", cause);
        closeOnFlush(ctx.channel());
    }

    /**
     * Closes the specified channel after all queued write requests are flushed.
     */
    static void closeOnFlush(Channel ch) {
        if (ch.isActive()) {
            ch.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE);
        }
    }
}
