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

package org.apache.rocketmq.proxy.grpc.v2;

import apache.rocketmq.v2.Address;
import apache.rocketmq.v2.AddressScheme;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.Endpoints;
import apache.rocketmq.v2.MessageQueue;
import apache.rocketmq.v2.QueryRouteRequest;
import apache.rocketmq.v2.QueryRouteResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.TelemetryCommand;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.stub.StreamObserver;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import org.apache.rocketmq.common.constant.GrpcConstants;
import org.apache.rocketmq.proxy.common.ProxyContext;
import org.apache.rocketmq.proxy.config.InitConfigTest;
import org.apache.rocketmq.proxy.grpc.pipeline.ContextInitPipeline;
import org.apache.rocketmq.proxy.grpc.pipeline.RequestPipeline;
import org.apache.rocketmq.proxy.grpc.v2.channel.GrpcChannelManager;
import org.apache.rocketmq.proxy.grpc.v2.client.ClientActivity;
import org.apache.rocketmq.proxy.grpc.v2.common.GrpcClientSettingsManager;
import org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder;
import org.apache.rocketmq.proxy.processor.MessagingProcessor;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

@RunWith(MockitoJUnitRunner.class)
public class GrpcMessagingApplicationTest extends InitConfigTest {
    protected static final String REMOTE_ADDR = "192.168.0.1:8080";
    protected static final String LOCAL_ADDR = "127.0.0.1:8080";
    protected static final String CLIENT_ID = "client-id" + UUID.randomUUID();
    protected static final String JAVA = "JAVA";
    @Mock
    StreamObserver<QueryRouteResponse> queryRouteResponseStreamObserver;
    @Mock
    GrpcMessagingActivity grpcMessagingActivity;
    @Mock
    StreamObserver<TelemetryCommand> telemetryResponse;
    GrpcMessagingApplication grpcMessagingApplication;

    private static final String TOPIC = "topic";
    private static Endpoints grpcEndpoints = Endpoints.newBuilder()
        .setScheme(AddressScheme.IPv4)
        .addAddresses(Address.newBuilder().setHost("127.0.0.1").setPort(8080).build())
        .addAddresses(Address.newBuilder().setHost("127.0.0.2").setPort(8080).build())
        .build();

    @Before
    public void setUp() throws Throwable {
        super.before();
        RequestPipeline pipeline = (context, headers, request) -> {
        };
        pipeline = pipeline.pipe(new ContextInitPipeline());
        grpcMessagingApplication = new GrpcMessagingApplication(grpcMessagingActivity, pipeline);
    }

    @Test
    public void pipelineFailureAfterWorkerErrorDoesNotWriteAgain() throws Exception {
        ClientActivity clients = new ClientActivity(Mockito.mock(MessagingProcessor.class),
            Mockito.mock(GrpcClientSettingsManager.class), Mockito.mock(GrpcChannelManager.class));
        Mockito.when(grpcMessagingActivity.telemetry(telemetryResponse)).thenReturn(clients.telemetry(telemetryResponse));
        StreamObserver<TelemetryCommand> stream = grpcMessagingApplication.telemetry(telemetryResponse);
        try {
            Metadata headers = new Metadata();
            headers.put(GrpcConstants.CLIENT_ID, CLIENT_ID);
            headers.put(GrpcConstants.LANGUAGE, JAVA);
            TelemetryCommand invalid = TelemetryCommand.newBuilder().setSettings(Settings.getDefaultInstance()).build();
            Context.current().withValue(GrpcConstants.METADATA, headers).run(() -> stream.onNext(invalid));
            Mockito.verify(telemetryResponse, Mockito.timeout(3000)).onError(Mockito.any());
            Context.current().withValue(GrpcConstants.METADATA, new Metadata()).run(() -> stream.onNext(invalid));
            stream.onCompleted();
            Mockito.verifyNoMoreInteractions(telemetryResponse);
        } finally {
            grpcMessagingApplication.shutdown();
        }
    }

    @Test
    public void failedTelemetryValidationClosesQueuedSettings() throws Exception {
        checkQueuedSettingsAfterTermination(false, Code.CLIENT_ID_REQUIRED);
    }

    @Test
    public void rejectedTelemetryTaskClosesQueuedSettings() throws Exception {
        checkQueuedSettingsAfterTermination(true, Code.TOO_MANY_REQUESTS);
    }

    private void checkQueuedSettingsAfterTermination(boolean rejectTask, Code expectedCode) throws Exception {
        GrpcChannelManager channels = Mockito.mock(GrpcChannelManager.class);
        ClientActivity clients = new ClientActivity(Mockito.mock(MessagingProcessor.class),
            Mockito.mock(GrpcClientSettingsManager.class), channels);
        Mockito.when(grpcMessagingActivity.telemetry(telemetryResponse)).thenReturn(clients.telemetry(telemetryResponse));
        StreamObserver<TelemetryCommand> stream = grpcMessagingApplication.telemetry(telemetryResponse);
        ThreadPoolExecutor executor = grpcMessagingApplication.clientManagerThreadPoolExecutor;
        executor.setCorePoolSize(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        executor.execute(release::join);
        try {
            Settings.Builder settings = Settings.newBuilder();
            settings.getPublishingBuilder().addTopics(Resource.newBuilder().setName(TOPIC));
            TelemetryCommand command = TelemetryCommand.newBuilder().setSettings(settings).build();
            Metadata headers = new Metadata();
            headers.put(GrpcConstants.CLIENT_ID, CLIENT_ID);
            headers.put(GrpcConstants.LANGUAGE, JAVA);
            Context context = Context.current().withValue(GrpcConstants.METADATA, headers);
            context.run(() -> stream.onNext(command));
            Runnable queued = executor.getQueue().remove();
            if (rejectTask) {
                executor.shutdown();
                context.run(() -> stream.onNext(command));
            } else {
                Context.current().withValue(GrpcConstants.METADATA, new Metadata()).run(() -> stream.onNext(command));
            }
            queued.run();
            stream.onCompleted();
            Mockito.verify(channels, Mockito.never()).createChannel(Mockito.any(), Mockito.anyString());
            ArgumentCaptor<TelemetryCommand> reply = ArgumentCaptor.forClass(TelemetryCommand.class);
            Mockito.verify(telemetryResponse).onNext(reply.capture());
            assertEquals(expectedCode, reply.getValue().getStatus().getCode());
            Mockito.verify(telemetryResponse).onCompleted();
            Mockito.verifyNoMoreInteractions(telemetryResponse);
        } finally {
            release.complete(null);
            grpcMessagingApplication.shutdown();
        }
    }

    @Test
    public void testQueryRoute() {
        Metadata metadata = new Metadata();
        metadata.put(GrpcConstants.CLIENT_ID, CLIENT_ID);
        metadata.put(GrpcConstants.LANGUAGE, JAVA);
        metadata.put(GrpcConstants.REMOTE_ADDRESS, REMOTE_ADDR);
        metadata.put(GrpcConstants.LOCAL_ADDRESS, LOCAL_ADDR);
        
        Assert.assertNotNull(Context.current()
            .withValue(GrpcConstants.METADATA, metadata)
            .attach());

        CompletableFuture<QueryRouteResponse> future = new CompletableFuture<>();
        QueryRouteRequest request = QueryRouteRequest.newBuilder()
            .setEndpoints(grpcEndpoints)
            .setTopic(Resource.newBuilder().setName(TOPIC).build())
            .build();
        Mockito.when(grpcMessagingActivity.queryRoute(Mockito.any(ProxyContext.class), Mockito.eq(request)))
            .thenReturn(future);
        QueryRouteResponse response = QueryRouteResponse.newBuilder()
            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, Code.OK.name()))
            .addMessageQueues(MessageQueue.getDefaultInstance())
            .build();
        grpcMessagingApplication.queryRoute(request, queryRouteResponseStreamObserver);
        future.complete(response);
        await().untilAsserted(() -> {
            Mockito.verify(queryRouteResponseStreamObserver, Mockito.times(1)).onNext(Mockito.same(response));
        });
    }

    @Test
    public void testQueryRouteWithBadClientID() {
        Metadata metadata = new Metadata();
        metadata.put(GrpcConstants.LANGUAGE, JAVA);
        metadata.put(GrpcConstants.REMOTE_ADDRESS, REMOTE_ADDR);
        metadata.put(GrpcConstants.LOCAL_ADDRESS, LOCAL_ADDR);

        Assert.assertNotNull(Context.current()
            .withValue(GrpcConstants.METADATA, metadata)
            .attach());

        QueryRouteRequest request = QueryRouteRequest.newBuilder()
            .setEndpoints(grpcEndpoints)
            .setTopic(Resource.newBuilder().setName(TOPIC).build())
            .build();
        grpcMessagingApplication.queryRoute(request, queryRouteResponseStreamObserver);

        ArgumentCaptor<QueryRouteResponse> responseArgumentCaptor = ArgumentCaptor.forClass(QueryRouteResponse.class);
        await().untilAsserted(() -> {
            Mockito.verify(queryRouteResponseStreamObserver, Mockito.times(1)).onNext(responseArgumentCaptor.capture());
        });

        assertEquals(Code.CLIENT_ID_REQUIRED, responseArgumentCaptor.getValue().getStatus().getCode());
    }
}
