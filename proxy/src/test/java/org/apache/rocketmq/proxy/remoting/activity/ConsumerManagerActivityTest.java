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

package org.apache.rocketmq.proxy.remoting.activity;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.config.InitConfigTest;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.junit.After;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsumerManagerActivityTest extends InitConfigTest {
    @After
    public void resetJsonConfig() {
        ConfigurationManager.getRemotingJsonConfig().update(false, false, false);
    }

    @Test
    public void forwardSnakeCaseLockAndUnlockUnchanged() throws Exception {
        ConfigurationManager.getRemotingJsonConfig().update(true, false, false);
        assertForwardedUnchanged("{\"consumer_group\":\"group-A\",\"client_id\":\"client-A\","
            + "\"mq_set\":[{\"topic\":\"topic-A\",\"broker_name\":\"broker-A\",\"queue_id\":3}]}");
    }

    @Test
    public void forwardUnquotedLockAndUnlockUnchanged() throws Exception {
        ConfigurationManager.getRemotingJsonConfig().update(false, true, false);
        assertForwardedUnchanged("{consumerGroup:\"group-A\",clientId:\"client-A\","
            + "mqSet:[{topic:\"topic-A\",brokerName:\"broker-A\",queueId:3}]}");
    }

    private void assertForwardedUnchanged(String json) throws Exception {
        MessagingProcessor processor = mock(MessagingProcessor.class);
        ConsumerManagerActivity activity = new ConsumerManagerActivity(null, processor);
        ProxyContext context = ProxyContext.create();
        for (int code : new int[] {RequestCode.LOCK_BATCH_MQ, RequestCode.UNLOCK_BATCH_MQ}) {
            RemotingCommand request = RemotingCommand.createRequestCommand(code, null);
            request.setBody(json.getBytes(StandardCharsets.UTF_8));
            when(processor.request(eq(context), eq("broker-A"), same(request), anyLong()))
                .thenReturn(new CompletableFuture<>());
            activity.processRequest0(null, request, context);
            verify(processor).request(eq(context), eq("broker-A"), same(request), anyLong());
            assertThat(request.getBody()).isEqualTo(json.getBytes(StandardCharsets.UTF_8));
        }
    }
}
