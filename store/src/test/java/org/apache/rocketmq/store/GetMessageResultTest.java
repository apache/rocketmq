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
package org.apache.rocketmq.store;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.Assert;
import org.junit.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class GetMessageResultTest {

    @Test
    public void testEmptyReleaseAndMutableViews() {
        GetMessageResult result = new GetMessageResult();
        result.release();
        List<SelectMappedBufferResult> buffers = result.getMessageMapedList();
        List<ByteBuffer> bytes = result.getMessageBufferList();
        List<Long> offsets = result.getMessageQueueOffset();
        SelectMappedBufferResult mapped = mock(SelectMappedBufferResult.class);
        result.addMessage(mapped, 17);
        Assert.assertSame(mapped, buffers.get(0));
        Assert.assertEquals(1, bytes.size());
        Assert.assertEquals(Long.valueOf(17), offsets.get(0));
        offsets.clear();
        Assert.assertTrue(result.getMessageQueueOffset().isEmpty());
        result.release();
        verify(mapped).release();
    }

    @Test
    public void testConcurrentReadersGetTheSameLists() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            CyclicBarrier start = new CyclicBarrier(2);
            for (int i = 0; i < 100; i++) {
                GetMessageResult result = new GetMessageResult();
                Future<Object[]> other = executor.submit(() -> {
                    start.await();
                    return new Object[] {result.getMessageMapedList(), result.getMessageBufferList(), result.getMessageQueueOffset()};
                });
                start.await();
                Object[] local = {result.getMessageMapedList(), result.getMessageBufferList(), result.getMessageQueueOffset()};
                Object[] remote = other.get();
                for (int j = 0; j < local.length; j++) {
                    Assert.assertSame(local[j], remote[j]);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(expected = UnsupportedOperationException.class)
    public void testNoMatchKeepsItsImmutableLists() {
        GetMessageResult.NO_MATCH_LOGIC_QUEUE.getMessageQueueOffset().add(1L);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNegativeExplicitCapacityStillFailsAtConstruction() {
        new GetMessageResult(-1);
    }

    @Test
    public void testAddMessage() {
        GetMessageResult getMessageResult = new GetMessageResult();
        SelectMappedBufferResult mappedBufferResult1 = new SelectMappedBufferResult(0, null, 4 * 1024, null);
        getMessageResult.addMessage(mappedBufferResult1);

        SelectMappedBufferResult mappedBufferResult2 = new SelectMappedBufferResult(0, null, 2 * 4 * 1024, null);
        getMessageResult.addMessage(mappedBufferResult2, 0);

        SelectMappedBufferResult mappedBufferResult3 = new SelectMappedBufferResult(0, null, 4 * 4 * 1024, null);
        getMessageResult.addMessage(mappedBufferResult3, 0, 2);

        Assert.assertEquals(getMessageResult.getMessageQueueOffset().size(), 2);
        Assert.assertEquals(getMessageResult.getMessageBufferList().size(), 3);
        Assert.assertEquals(getMessageResult.getMessageMapedList().size(), 3);
        Assert.assertEquals(getMessageResult.getMessageCount(), 4);
        Assert.assertEquals(getMessageResult.getMsgCount4Commercial(), 1 + 2 + 4);
        Assert.assertEquals(getMessageResult.getBufferTotalSize(), (1 + 2 + 4) * 4 * 1024);
    }
}
