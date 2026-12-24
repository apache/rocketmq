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

import apache.rocketmq.v2.ClientType;
import io.netty.channel.Channel;
import java.util.HashMap;
import java.util.Map;

public class ProxyContext {
    public static final String INNER_ACTION_PREFIX = "Inner";
    private static final int DEFAULT_INITIAL_CAPACITY = 64;

    private final ProxyContext parent;
    private final Map<String, Object> value;

    public ProxyContext() {
        this.parent = null;
        this.value = new HashMap<>(DEFAULT_INITIAL_CAPACITY);
    }

    protected ProxyContext(ProxyContext parent) {
        this.parent = parent;
        // Most children override one key. Avoid resizing on the first put.
        this.value = new HashMap<>(1, 1.0f);
    }

    /**
     * Create a child that inherits values without copying the parent map.
     * Finish initializing the parent before dispatch and treat it and inherited
     * values as read-only afterwards. Each concurrent writer needs its own child.
     */
    public ProxyContext fork() {
        return new ProxyContext(this);
    }

    public static ProxyContext create() {
        return new ProxyContext();
    }

    public static ProxyContext createForInner(String actionName) {
        return create().setAction(INNER_ACTION_PREFIX + actionName);
    }

    public static ProxyContext createForInner(Class<?> clazz) {
        return createForInner(clazz.getSimpleName());
    }

    /**
     * Root contexts expose their original map. Children materialize a merged snapshot.
     * Use withVal or a typed setter to write to a child.
     */
    public Map<String, Object> getValue() {
        if (parent == null) {
            return value;
        }
        Map<String, Object> snapshot = new HashMap<>();
        copyValuesTo(snapshot);
        return snapshot;
    }

    private void copyValuesTo(Map<String, Object> target) {
        if (parent != null) {
            parent.copyValuesTo(target);
        }
        target.putAll(value);
    }

    public ProxyContext withVal(String key, Object val) {
        this.value.put(key, val);
        return this;
    }

    @SuppressWarnings("unchecked")
    public <T> T getVal(String key) {
        // An explicit null hides an inherited value.
        if (parent != null && !value.containsKey(key)) {
            return parent.getVal(key);
        }
        return (T) value.get(key);
    }

    public ProxyContext setLocalAddress(String localAddress) {
        this.withVal(ContextVariable.LOCAL_ADDRESS, localAddress);
        return this;
    }

    public String getLocalAddress() {
        return this.getVal(ContextVariable.LOCAL_ADDRESS);
    }

    public ProxyContext setRemoteAddress(String remoteAddress) {
        this.withVal(ContextVariable.REMOTE_ADDRESS, remoteAddress);
        return this;
    }

    public String getRemoteAddress() {
        return this.getVal(ContextVariable.REMOTE_ADDRESS);
    }

    public ProxyContext setClientID(String clientID) {
        this.withVal(ContextVariable.CLIENT_ID, clientID);
        return this;
    }

    public String getClientID() {
        return this.getVal(ContextVariable.CLIENT_ID);
    }

    public ProxyContext setChannel(Channel channel) {
        this.withVal(ContextVariable.CHANNEL, channel);
        return this;
    }

    public Channel getChannel() {
        return this.getVal(ContextVariable.CHANNEL);
    }

    public ProxyContext setLanguage(String language) {
        this.withVal(ContextVariable.LANGUAGE, language);
        return this;
    }

    public String getLanguage() {
        return this.getVal(ContextVariable.LANGUAGE);
    }

    public ProxyContext setClientVersion(String clientVersion) {
        this.withVal(ContextVariable.CLIENT_VERSION, clientVersion);
        return this;
    }

    public String getClientVersion() {
        return this.getVal(ContextVariable.CLIENT_VERSION);
    }

    public ProxyContext setRemainingMs(Long remainingMs) {
        this.withVal(ContextVariable.REMAINING_MS, remainingMs);
        return this;
    }

    public Long getRemainingMs() {
        return this.getVal(ContextVariable.REMAINING_MS);
    }

    public ProxyContext setAction(String action) {
        this.withVal(ContextVariable.ACTION, action);
        return this;
    }

    public String getAction() {
        return this.getVal(ContextVariable.ACTION);
    }

    public ProxyContext setProtocolType(String protocol) {
        this.withVal(ContextVariable.PROTOCOL_TYPE, protocol);
        return this;
    }

    public String getProtocolType() {
        return this.getVal(ContextVariable.PROTOCOL_TYPE);
    }

    public ProxyContext setNamespace(String namespace) {
        this.withVal(ContextVariable.NAMESPACE, namespace);
        return this;
    }

    public String getNamespace() {
        return this.getVal(ContextVariable.NAMESPACE);
    }

    public void setClientType(String clientType) {
        this.withVal(ContextVariable.CLIENT_TYPE, clientType);
    }

    public String getClientType() {
        return this.getVal(ContextVariable.CLIENT_TYPE);
    }

    public boolean isLiteConsumer() {
        String clientType = this.getClientType();
        return ClientType.LITE_PUSH_CONSUMER.name().equals(clientType)
            || ClientType.LITE_SIMPLE_CONSUMER.name().equals(clientType);
    }

}
