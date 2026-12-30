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
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.auth.authentication.model.User;

public class ProxyContext {
    public static final String INNER_ACTION_PREFIX = "Inner";
    private static final int DEFAULT_INITIAL_CAPACITY = 64;
    private final Map<String, Object> value = new HashMap<>(DEFAULT_INITIAL_CAPACITY);

    public static ProxyContext create() {
        return new ProxyContext();
    }

    public static ProxyContext createForInner(String actionName) {
        return create().setAction(INNER_ACTION_PREFIX + actionName);
    }

    public static ProxyContext createForInner(Class<?> clazz) {
        return createForInner(clazz.getSimpleName());
    }

    public Map<String, Object> getValue() {
        return this.value;
    }

    public ProxyContext withVal(String key, Object val) {
        this.value.put(key, val);
        return this;
    }

    public <T> T getVal(String key) {
        return (T) this.value.get(key);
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

    public void bindGrpcSession(String principal) {
        if (StringUtils.isBlank(getClientID())) {
            return;
        }
        String clientId = escape(getClientID());
        String namespace = getNamespaceV2();
        if (StringUtils.isNotBlank(namespace)) {
            clientId += "#Instance:" + escape(namespace);
        }
        String subject = StringUtils.isBlank(principal) ? "anon" : User.of(escape(principal)).getSubjectKey();
        withVal(ContextVariable.SESSION_KEY, clientId + "#" + subject);
        withVal(ContextVariable.SESSION_PRINCIPAL, StringUtils.isBlank(principal) ? null : principal);
    }

    private static String escape(String value) {
        return value.replace("%", "%25").replace("#", "%23").replace(":", "%3A");
    }

    public String getSessionKey() {
        String key = getVal(ContextVariable.SESSION_KEY);
        return key == null ? getClientID() : key;
    }

    public String getSessionPrincipal() {
        return getVal(ContextVariable.SESSION_PRINCIPAL);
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

    // Only the server-resolved instance participates in session isolation.
    public String getNamespaceV2() {
        return this.getVal(ContextVariable.NAMESPACE_V2);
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
