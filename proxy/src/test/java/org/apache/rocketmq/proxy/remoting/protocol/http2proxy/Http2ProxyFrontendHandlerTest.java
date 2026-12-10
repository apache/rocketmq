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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import java.net.ConnectException;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class Http2ProxyFrontendHandlerTest {
    @Test
    public void buffersInOrderUntilConnectedThenForwardsDirectly() {
        EmbeddedChannel backend = new EmbeddedChannel();
        EmbeddedChannel frontend = new EmbeddedChannel();
        ChannelPromise connect = backend.newPromise();
        try {
            frontend.pipeline().addLast(new Http2ProxyFrontendHandler(connect, null));
            assertFalse(frontend.config().isAutoRead());
            ByteBuf first = Unpooled.buffer().writeByte(1);
            ByteBuf second = Unpooled.buffer().writeByte(2);
            frontend.writeInbound(first, second);
            assertNull(backend.readOutbound());

            connect.setSuccess();
            assertTrue(frontend.config().isAutoRead());
            assertForwarded(backend, first);
            assertForwarded(backend, second);

            ByteBuf third = Unpooled.buffer().writeByte(3);
            frontend.writeInbound(third);
            assertForwarded(backend, third);
            assertNull(backend.readOutbound());
        } finally {
            frontend.finishAndReleaseAll();
            backend.finishAndReleaseAll();
        }
    }

    private void assertForwarded(EmbeddedChannel channel, ByteBuf expected) {
        ByteBuf actual = channel.readOutbound();
        assertSame(expected, actual);
        actual.release();
    }

    @Test
    public void releasesBufferedReadsOnConnectFailure() {
        assertPendingReadsReleased(false);
    }

    @Test
    public void releasesBufferedReadsWhenFrontendClosesFirst() {
        assertPendingReadsReleased(true);
    }

    private void assertPendingReadsReleased(boolean closeFrontend) {
        EmbeddedChannel backend = new EmbeddedChannel();
        EmbeddedChannel frontend = new EmbeddedChannel();
        ChannelPromise connect = backend.newPromise();
        try {
            frontend.pipeline().addLast(new Http2ProxyFrontendHandler(connect, null));
            ByteBuf first = Unpooled.buffer().writeByte(1);
            ByteBuf second = Unpooled.buffer().writeByte(2);
            frontend.writeInbound(first, second);
            if (closeFrontend) {
                frontend.close();
                connect.setSuccess();
            } else {
                connect.setFailure(new ConnectException());
            }
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
            assertFalse(frontend.isOpen());
            assertFalse(backend.isOpen());
            assertNull(backend.readOutbound());
        } finally {
            frontend.finishAndReleaseAll();
            backend.finishAndReleaseAll();
        }
    }
}
