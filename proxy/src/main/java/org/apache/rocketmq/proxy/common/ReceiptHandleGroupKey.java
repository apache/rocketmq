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

package org.apache.rocketmq.proxy.common;

import com.google.common.base.MoreObjects;
import com.google.common.base.Objects;
import io.netty.channel.Channel;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcClientChannel;

public class ReceiptHandleGroupKey {
    protected final Channel channel;
    protected final String group;

    public ReceiptHandleGroupKey(Channel channel, String group) {
        this.channel = channel;
        this.group = group;
    }

    protected String getChannelId() {
        return channel.id().asLongText();
    }

    public String getGroup() {
        return group;
    }

    public Channel getChannel() {
        return channel;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ReceiptHandleGroupKey key = (ReceiptHandleGroupKey) o;
        // A recreated gRPC channel reuses the session key while its predecessor may still be draining.
        if (channel != key.channel && (channel instanceof GrpcClientChannel || key.channel instanceof GrpcClientChannel)) {
            return false;
        }
        return Objects.equal(getChannelId(), key.getChannelId()) && Objects.equal(group, key.group);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(getChannelId(), group);
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this)
            .add("channelId", channel instanceof GrpcClientChannel ? ((GrpcClientChannel) channel).getClientId() : getChannelId())
            .add("group", group)
            .toString();
    }
}
