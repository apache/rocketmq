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
import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.ConfigurationManager;
import org.apache.rocketmq.proxy.config.InitConfigTest;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.body.LockBatchRequestBody;
import org.apache.rocketmq.remoting.protocol.body.UnlockBatchRequestBody;
import org.junit.After;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsumerManagerActivityTest extends InitConfigTest {
    private static final String LEGACY = "{\"consumer_group\":\"group-A\",\"client_id\":\"client-A\","
        + "\"only_this_broker\":true,\"mq_set\":[{\"topic\":\"topic-A\",\"broker_name\":\"broker-A\",\"queue_id\":3}]}";

    @After
    public void resetJsonConfig() {
        ConfigurationManager.getRemotingJsonConfig().update(false, false, false);
    }

    @Test
    public void brokerCanDecodeForwardedLock() throws Exception {
        ConfigurationManager.getRemotingJsonConfig().update(true, false, false);
        RemotingCommand request = forward(RequestCode.LOCK_BATCH_MQ, LEGACY);
        LockBatchRequestBody body = LockBatchRequestBody.decode(request.getBody(), LockBatchRequestBody.class);
        assertThat(body.getMqSet()).containsExactly(new MessageQueue("topic-A", "broker-A", 3));
        assertThat(body.getConsumerGroup()).isEqualTo("group-A");
        assertThat(body.getClientId()).isEqualTo("client-A");
        assertThat(body.isOnlyThisBroker()).isTrue();
    }

    @Test
    public void brokerCanDecodeForwardedUnlock() throws Exception {
        ConfigurationManager.getRemotingJsonConfig().update(true, false, false);
        RemotingCommand request = forward(RequestCode.UNLOCK_BATCH_MQ, LEGACY);
        UnlockBatchRequestBody body = UnlockBatchRequestBody.decode(request.getBody(), UnlockBatchRequestBody.class);
        assertThat(body.getMqSet()).containsExactly(new MessageQueue("topic-A", "broker-A", 3));
        assertThat(body.getConsumerGroup()).isEqualTo("group-A");
        assertThat(body.getClientId()).isEqualTo("client-A");
        assertThat(body.isOnlyThisBroker()).isTrue();
    }

    @Test
    public void preserveOriginalBytesForPassThroughSignaturesAndDisabledOptions() throws Exception {
        String standard = "{ \"consumerGroup\":\"group-A\",\"clientId\":\"client-A\","
            + "\"mqSet\":[{\"topic\":\"topic-A\",\"brokerName\":\"broker-A\",\"queueId\":3}]}";
        for (int code : new int[] {RequestCode.LOCK_BATCH_MQ, RequestCode.UNLOCK_BATCH_MQ}) {
            ConfigurationManager.getRemotingJsonConfig().update(false, false, false);
            assertThat(forward(code, standard).getBody()).isEqualTo(standard.getBytes(StandardCharsets.UTF_8));
            ConfigurationManager.getRemotingJsonConfig().update(true, false, false);
            RemotingCommand signed = forward(code, standard, true, false);
            assertThat(signed.getBody()).isEqualTo(standard.getBytes(StandardCharsets.UTF_8));
            assertThat(signed.getExtFields()).containsEntry(SessionCredentials.SIGNATURE, "client-signature");
            assertThat(forward(code, LEGACY, true, false).getBody()).isEqualTo(LEGACY.getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    public void normalizeBeforeBrokerClientSigns() throws Exception {
        ConfigurationManager.getRemotingJsonConfig().update(true, true, false);
        AclClientRPCHook hook = new AclClientRPCHook(new SessionCredentials("proxy", "test-secret"));
        String unquoted = "{consumerGroup:\"group-A\",clientId:\"client-A\","
            + "mqSet:[{topic:\"topic-A\",brokerName:\"broker-A\",queueId:3}]}";
        for (int code : new int[] {RequestCode.LOCK_BATCH_MQ, RequestCode.UNLOCK_BATCH_MQ}) {
            for (String json : new String[] {LEGACY, unquoted}) {
                RemotingCommand request = forward(code, json, true, true);
                assertThat(new String(request.getBody(), StandardCharsets.UTF_8)).contains("\"mqSet\"");
                hook.doBeforeRequest("broker-A", request);
                RemotingCommand expected = RemotingCommand.createRequestCommand(code, null);
                expected.setBody(request.getBody());
                hook.doBeforeRequest("broker-A", expected);
                assertThat(request.getExtFields()).isEqualTo(expected.getExtFields());
            }
        }
    }

    private RemotingCommand forward(int code, String json) throws Exception {
        return forward(code, json, false, false);
    }

    private RemotingCommand forward(int code, String json, boolean signed, boolean reSign) throws Exception {
        MessagingProcessor processor = mock(MessagingProcessor.class);
        ConsumerManagerActivity activity = new ConsumerManagerActivity(null, processor);
        RemotingCommand request = RemotingCommand.createRequestCommand(code, null);
        request.setBody(json.getBytes(StandardCharsets.UTF_8));
        if (signed) {
            request.addExtField(SessionCredentials.SIGNATURE, "client-signature");
            when(processor.signsBrokerRequests()).thenReturn(reSign);
        }
        ProxyContext context = ProxyContext.create();
        when(processor.request(eq(context), eq("broker-A"), any(), anyLong())).thenReturn(new CompletableFuture<>());
        activity.processRequest0(null, request, context);
        ArgumentCaptor<RemotingCommand> forwarded = ArgumentCaptor.forClass(RemotingCommand.class);
        verify(processor).request(eq(context), eq("broker-A"), forwarded.capture(), anyLong());
        return forwarded.getValue();
    }
}
