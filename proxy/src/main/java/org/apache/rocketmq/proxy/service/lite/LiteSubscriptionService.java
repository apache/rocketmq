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

package org.apache.rocketmq.proxy.service.lite;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.apache.rocketmq.client.impl.mqclient.MQClientAPIFactory;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.lite.LiteSubscriptionDTO;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.service.route.AddressableMessageQueue;
import org.apache.rocketmq.proxy.service.route.MessageQueueView;
import org.apache.rocketmq.proxy.service.route.TopicRouteService;

public class LiteSubscriptionService {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.PROXY_LOGGER_NAME);

    protected final TopicRouteService topicRouteService;
    protected final MQClientAPIFactory mqClientAPIFactory;

    public LiteSubscriptionService(TopicRouteService topicRouteService, MQClientAPIFactory mqClientAPIFactory) {
        this.topicRouteService = topicRouteService;
        this.mqClientAPIFactory = mqClientAPIFactory;
    }

    public CompletableFuture<Void> syncLiteSubscription(ProxyContext ctx,
        LiteSubscriptionDTO liteSubscriptionDTO, long timeoutMillis) {
        Supplier<CompletableFuture<Void>> send;
        try {
            send = prepareSyncLiteSubscription(ctx, liteSubscriptionDTO, timeoutMillis);
        } catch (Exception e) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            future.completeExceptionally(e);
            return future;
        }
        return send.get();
    }

    public Supplier<CompletableFuture<Void>> prepareSyncLiteSubscription(ProxyContext ctx,
        LiteSubscriptionDTO liteSubscriptionDTO, long timeoutMillis) throws Exception {
        MessageQueueView view = topicRouteService.getAllMessageQueueView(ctx, liteSubscriptionDTO.getTopic());
        List<AddressableMessageQueue> readQueues = view.getReadSelector().getBrokerActingQueues();
        return () -> CompletableFuture.allOf(
            readQueues
                .stream()
                .map(writeQ ->
                    mqClientAPIFactory.getClient().syncLiteSubscriptionAsync(
                        writeQ.getBrokerAddr(),
                        liteSubscriptionDTO,
                        timeoutMillis
                    ))
                .toArray(CompletableFuture[]::new)
        );
    }

}
