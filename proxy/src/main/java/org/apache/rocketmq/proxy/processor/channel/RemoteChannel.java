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

package org.apache.rocketmq.proxy.processor.channel;

import com.google.common.base.MoreObjects;
import io.netty.channel.Channel;
import io.netty.channel.ChannelId;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.proxy.service.channel.SimpleChannel;

public class RemoteChannel extends SimpleChannel implements ChannelExtendAttributeGetter {
    protected final ChannelProtocolType type;
    protected final String remoteProxyIp;
    private final String sessionId;
    private final String instanceId;
    private final String sessionKeyHash;
    protected volatile String extendAttribute;

    public RemoteChannel(String remoteProxyIp, String remoteAddress, String localAddress, ChannelProtocolType type, String extendAttribute) {
        this(remoteProxyIp, remoteAddress, localAddress, type, extendAttribute, null, null);
    }

    public RemoteChannel(String remoteProxyIp, String remoteAddress, String localAddress, ChannelProtocolType type,
        String extendAttribute, String sessionId, String instanceId) {
        this(remoteProxyIp, remoteAddress, localAddress, type, extendAttribute, sessionId, instanceId, null);
    }

    public RemoteChannel(String remoteProxyIp, String remoteAddress, String localAddress, ChannelProtocolType type,
        String extendAttribute, String sessionId, String instanceId, String sessionKeyHash) {
        super(null,
            new RemoteChannelId(remoteProxyIp, remoteAddress, localAddress, type, sessionId),
            remoteAddress, localAddress);
        this.type = type;
        this.remoteProxyIp = remoteProxyIp;
        this.sessionId = StringUtils.isBlank(sessionId) ? null : sessionId;
        this.instanceId = instanceId;
        this.sessionKeyHash = StringUtils.trimToNull(sessionKeyHash);
        this.extendAttribute = extendAttribute;
    }

    public static class RemoteChannelId implements ChannelId {

        private final String id;

        public RemoteChannelId(String remoteProxyIp, String remoteAddress, String localAddress, ChannelProtocolType type) {
            this(remoteProxyIp, remoteAddress, localAddress, type, null);
        }

        public RemoteChannelId(String remoteProxyIp, String remoteAddress, String localAddress, ChannelProtocolType type,
            String sessionId) {
            this.id = remoteProxyIp + "@" + remoteAddress + "@" + localAddress + "@" + type
                + (StringUtils.isBlank(sessionId) ? "" : "@" + sessionId);
        }

        @Override
        public String asShortText() {
            return this.id;
        }

        @Override
        public String asLongText() {
            return this.id;
        }

        @Override
        public int compareTo(ChannelId o) {
            return this.id.compareTo(o.asLongText());
        }

        @Override
        public String toString() {
            return MoreObjects.toStringHelper(this)
                .add("id", id)
                .toString();
        }
    }

    @Override
    public boolean isWritable() {
        return false;
    }

    public ChannelProtocolType getType() {
        return type;
    }

    public String encode() {
        return RemoteChannelSerializer.toJson(this);
    }

    public static RemoteChannel decode(String data) {
        return RemoteChannelSerializer.decodeFromJson(data);
    }

    public static RemoteChannel create(Channel channel) {
        if (channel instanceof RemoteChannelConverter) {
            return ((RemoteChannelConverter) channel).toRemoteChannel();
        }
        return null;
    }

    public String getSessionId() {
        return sessionId;
    }

    public String getSessionKeyHash() {
        return sessionKeyHash;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public String getRemoteProxyIp() {
        return remoteProxyIp;
    }

    public void setExtendAttribute(String extendAttribute) {
        this.extendAttribute = extendAttribute;
    }

    @Override
    public String getChannelExtendAttribute() {
        return this.extendAttribute;
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this)
            .add("channelId", id())
            .add("type", type)
            .add("remoteProxyIp", remoteProxyIp)
            .add("extendAttribute", extendAttribute)
            .toString();
    }
}
