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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.nio.charset.StandardCharsets;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RemotingJsonConfig;
import org.apache.rocketmq.remoting.protocol.heartbeat.HeartbeatData;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class RemotingJsonDecoderTest {
    @Test
    public void testReloadOnExistingChannelDoesNotChangeOtherDecoders() {
        RemotingJsonConfig options = new RemotingJsonConfig();
        NettyServerConfig serverConfig = new NettyServerConfig();
        serverConfig.setRemotingJsonConfig(options);
        EmbeddedChannel server = new EmbeddedChannel(new NettyDecoder(serverConfig));
        EmbeddedChannel other = new EmbeddedChannel(new NettyDecoder());
        String header = "{\"code\":34,\"ext_fields\":{\"b\":\"topic\"}}";
        byte[] heartbeat = "{\"client_id\":\"client\"}".getBytes(StandardCharsets.UTF_8);
        try {
            assertThat(read(server, header, heartbeat).getExtFields()).isNull();
            options.update(true, true, true);
            RemotingCommand command = read(server, "{code:34,\"ext_fields\":{\"i\":\"KEYS\\u0001key\\u0002\"},"
                + "\"body\":\"AQID\"}", heartbeat);
            assertThat(command.getCode()).isEqualTo(34);
            assertThat(command.getExtFields()).containsKey("i");
            assertThat(command.getBody()).isEqualTo(heartbeat);
            assertThat(HeartbeatData.decode(command.getBody(), HeartbeatData.class, options)
                .getClientID()).isEqualTo("client");
            assertThat(read(other, header, heartbeat).getExtFields()).isNull();
            assertThat(HeartbeatData.decode(heartbeat, HeartbeatData.class).getClientID()).isNull();

            options.update(false, false, false);
            assertThat(read(server, header, heartbeat).getExtFields()).isNull();
            assertThat(HeartbeatData.decode(heartbeat, HeartbeatData.class, options).getClientID()).isNull();
        } finally {
            server.finishAndReleaseAll();
            other.finishAndReleaseAll();
        }
    }

    private RemotingCommand read(EmbeddedChannel channel, String header, byte[] body) {
        byte[] json = header.getBytes(StandardCharsets.UTF_8);
        ByteBuf frame = Unpooled.buffer();
        frame.writeInt(4 + json.length + body.length).writeInt(json.length).writeBytes(json).writeBytes(body);
        assertThat(channel.writeInbound(frame)).isTrue();
        return channel.readInbound();
    }
}
