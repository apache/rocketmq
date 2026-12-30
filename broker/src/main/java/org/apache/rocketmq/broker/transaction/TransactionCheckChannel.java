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
package org.apache.rocketmq.broker.transaction;

import io.netty.channel.Channel;
import io.netty.util.Attribute;
import java.util.Objects;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.auth.authentication.context.AuthenticationContext;
import org.apache.rocketmq.auth.authentication.context.DefaultAuthenticationContext;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.netty.AttributeKeys;
import org.apache.rocketmq.remoting.netty.AttributeKeys.AuthenticatedPrincipal;

/** A remoting transport or a multiplexed producer stream with its own binding. */
public interface TransactionCheckChannel {
    Channel transactionCheckTransport();

    default Object transactionCheckLock() {
        return transactionCheckTransport().attr(AttributeKeys.AUTHENTICATED_PRINCIPAL);
    }

    default Object transactionCheckBinding() {
        return transactionCheckTransport().attr(AttributeKeys.AUTHENTICATED_PRINCIPAL).get();
    }

    default String transactionCheckPrincipal() {
        AuthenticatedPrincipal principal = (AuthenticatedPrincipal) transactionCheckBinding();
        return principal == null ? null : principal.username;
    }

    default String transactionCheckRemoteAddress() {
        return RemotingHelper.parseChannelRemoteAddr(transactionCheckTransport());
    }

    static void recordPrincipal(Channel channel, AuthConfig config, AuthenticationContext context) {
        if (!(context instanceof DefaultAuthenticationContext)
            || !config.isAuthenticationRequired(context.getRpcCode())) {
            return;
        }
        String username = ((DefaultAuthenticationContext) context).getUsername();
        if (StringUtils.isNotBlank(username)) {
            Attribute<AuthenticatedPrincipal> principal = channel.attr(AttributeKeys.AUTHENTICATED_PRINCIPAL);
            synchronized (principal) {
                AuthenticatedPrincipal current = principal.get();
                if (current == null || !username.equals(current.username)
                    || !Objects.equals(config.getConfigName(), current.configName)) {
                    principal.set(new AuthenticatedPrincipal(username, config.getConfigName()));
                }
            }
        }
    }
}
