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
package org.apache.rocketmq.store.logfile;

import com.sun.jna.NativeLong;
import com.sun.jna.Pointer;
import java.io.File;
import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.SystemUtils;
import org.apache.rocketmq.store.util.LibC;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DefaultMappedFileTest {

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    String path;

    @Before
    public void setUp() throws IOException {
        path = tmpFolder.newFolder("compaction").getAbsolutePath();
    }

    @Test
    public void testWriteFile() throws IOException {
        Files.write(Paths.get(path, "test.file"), "111".getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        Files.write(Paths.get(path, "test.file"), "111".getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        List<String> positions = Files.readAllLines(Paths.get(path, "test.file"), StandardCharsets.UTF_8);
        int p = Integer.parseInt(positions.stream().findFirst().orElse("0"));
        assertEquals(111, p);

        Files.write(Paths.get(path, "test.file"), "222".getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        positions = Files.readAllLines(Paths.get(path, "test.file"), StandardCharsets.UTF_8);
        p = Integer.parseInt(positions.stream().findFirst().orElse("0"));
        assertEquals(222, p);
    }

    @Test
    public void testIsLoadedWithRealMmap() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        DefaultMappedFile probe = new DefaultMappedFile(new File(path, "00000000000000000001").getAbsolutePath(), 4096);
        boolean mincoreAvailable = probe.isMincoreAvailable();
        int pageSize = probe.getPageSize();
        assertTrue(probe.destroy(0));
        Assume.assumeTrue("JNA LibC mincore is not available on this platform", mincoreAvailable);

        assertTrue(pageSize > 0);
        int fileSize = pageSize * 8;
        File mappedFilePath = new File(path, "00000000000000000000");

        DefaultMappedFile mappedFile = new DefaultMappedFile(mappedFilePath.getAbsolutePath(), fileSize);
        try {
            // Disable OS readahead so touching page 0 does not fault in adjacent pages.
            LibC.INSTANCE.madvise(
                new Pointer(mappedFile.directBufferAddress(mappedFile.getMappedByteBuffer())),
                new NativeLong(fileSize),
                LibC.MADV_RANDOM
            );

            // Newly mapped untouched pages are not resident in page cache.
            assertFalse(mappedFile.isLoaded(0, pageSize));
            assertFalse(mappedFile.isLoaded(pageSize, pageSize));

            // Touch only the first page.
            mappedFile.getMappedByteBuffer().put(0, (byte) 1);
            assertTrue(mappedFile.isLoaded(0, 64));
            assertTrue(mappedFile.isLoaded(0, pageSize));

            // Find the first non-resident page after page 0 (fault-around may touch nearby pages
            // on some kernels even with MADV_RANDOM).
            int unloadedPage = -1;
            for (int i = 1; i < fileSize / pageSize; i++) {
                if (!mappedFile.isLoaded((long) i * pageSize, pageSize)) {
                    unloadedPage = i;
                    break;
                }
            }
            assertTrue("Expected at least one non-resident page", unloadedPage > 0);

            // Cross-page range spanning resident page (unloadedPage - 1) and non-resident unloadedPage.
            long boundaryPos = (long) unloadedPage * pageSize - 16;
            assertFalse(mappedFile.isLoaded(boundaryPos, 32));

            // Touch the unloaded page; now the cross-page range is resident.
            mappedFile.getMappedByteBuffer().put(unloadedPage * pageSize, (byte) 2);
            assertTrue(mappedFile.isLoaded(boundaryPos, 32));

            // Edge cases: zero length, negative inputs, and out-of-bounds ranges.
            assertTrue(mappedFile.isLoaded(0, 0));
            assertTrue(mappedFile.isLoaded(fileSize, 0));
            assertFalse(mappedFile.isLoaded(-1, 0));
            assertFalse(mappedFile.isLoaded(fileSize + 1, 0));
            assertFalse(mappedFile.isLoaded(-1, 16));
            assertFalse(mappedFile.isLoaded(0, -1));
            assertFalse(mappedFile.isLoaded(fileSize, 1));
            assertFalse(mappedFile.isLoaded(fileSize - 8, 16));
        } finally {
            assertTrue(mappedFile.destroy(0));
        }

        // Destroyed mapped file must fail safe to false, including size == 0.
        assertFalse(mappedFile.isLoaded(0, 0));
        assertFalse(mappedFile.isLoaded(0, 16));
    }

    @Test
    public void testIsLoadedAlignsCrossPageAndExactBoundaryRanges() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        final int fakePageSize = 4096;
        final int fileSize = fakePageSize * 4;
        final long fakeBaseAddr = 0x100000000L;
        File mappedFilePath = new File(path, "00000000000000004096");

        final AtomicLong capturedAddr = new AtomicLong();
        final AtomicLong capturedLen = new AtomicLong();
        final AtomicInteger capturedVecLen = new AtomicInteger();
        final AtomicReference<byte[]> responseVec = new AtomicReference<>(new byte[] {1, 1});

        DefaultMappedFile mappedFile = new DefaultMappedFile(mappedFilePath.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int getPageSize() {
                return fakePageSize;
            }

            @Override
            long directBufferAddress(MappedByteBuffer mbb) {
                return fakeBaseAddr;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                capturedAddr.set(alignedAddr);
                capturedLen.set(alignedLength);
                capturedVecLen.set(vec.length);
                byte[] src = responseVec.get();
                System.arraycopy(src, 0, vec, 0, Math.min(src.length, vec.length));
                return 0;
            }
        };
        try {
            // Unaligned cross-page range: start = 0x100000FF6, len = 20 -> [0x100000000, len=4106, 2 pages].
            assertTrue(mappedFile.isLoaded(4086, 20));
            assertEquals(0x100000000L, capturedAddr.get());
            assertEquals(4106L, capturedLen.get());
            assertEquals(2, capturedVecLen.get());

            // Exact page boundary: 1 full page -> [0x100001000, len=4096, 1 page].
            responseVec.set(new byte[] {1});
            assertTrue(mappedFile.isLoaded(4096, 4096));
            assertEquals(0x100001000L, capturedAddr.get());
            assertEquals(4096L, capturedLen.get());
            assertEquals(1, capturedVecLen.get());

            // Exact page boundary + 1 byte -> [0x100001000, len=4097, 2 pages].
            responseVec.set(new byte[] {1, 1});
            assertTrue(mappedFile.isLoaded(4096, 4097));
            assertEquals(0x100001000L, capturedAddr.get());
            assertEquals(4097L, capturedLen.get());
            assertEquals(2, capturedVecLen.get());

            // Last byte of page 0 -> [0x100000000, len=4096, 1 page].
            responseVec.set(new byte[] {1});
            assertTrue(mappedFile.isLoaded(4095, 1));
            assertEquals(0x100000000L, capturedAddr.get());
            assertEquals(4096L, capturedLen.get());
            assertEquals(1, capturedVecLen.get());

            // Last byte of page 0 + first byte of page 1 -> [0x100000000, len=4097, 2 pages].
            responseVec.set(new byte[] {1, 1});
            assertTrue(mappedFile.isLoaded(4095, 2));
            assertEquals(0x100000000L, capturedAddr.get());
            assertEquals(4097L, capturedLen.get());
            assertEquals(2, capturedVecLen.get());

            // Partial residency (first page resident, second page absent) must return false.
            responseVec.set(new byte[] {1, 0});
            assertFalse(mappedFile.isLoaded(4086, 20));

            // Only low bit (0x01) indicates residency; upper bits must be ignored.
            responseVec.set(new byte[] {(byte) 0x03, (byte) 0x02});
            assertFalse(mappedFile.isLoaded(4086, 20));
            responseVec.set(new byte[] {(byte) 0x03, (byte) 0x05});
            assertTrue(mappedFile.isLoaded(4086, 20));
        } finally {
            assertTrue(mappedFile.destroy(0));
        }
    }

    @Test
    public void testIsLoadedHandlesUnsignedHighBitAddress() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        final int fakePageSize = 4096;
        final int fileSize = fakePageSize * 4;
        final long highBitBaseAddr = 0xFFFFFFFFFFFF0000L;
        assertTrue("Expected signed-negative 64-bit unsigned address", highBitBaseAddr < 0L);

        File mappedFilePath = new File(path, "00000000000000008192");
        final AtomicLong capturedAddr = new AtomicLong();
        final AtomicLong capturedLen = new AtomicLong();
        final AtomicInteger capturedVecLen = new AtomicInteger();

        DefaultMappedFile mappedFile = new DefaultMappedFile(mappedFilePath.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int getPageSize() {
                return fakePageSize;
            }

            @Override
            long directBufferAddress(MappedByteBuffer mbb) {
                return highBitBaseAddr;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                capturedAddr.set(alignedAddr);
                capturedLen.set(alignedLength);
                capturedVecLen.set(vec.length);
                Arrays.fill(vec, (byte) 1);
                return 0;
            }
        };
        try {
            // Unaligned cross-page on high-bit address: start = 0xFFFFFFFFFFFF0FF6, size = 20.
            assertTrue(mappedFile.isLoaded(4086, 20));
            assertEquals(0xFFFFFFFFFFFF0000L, capturedAddr.get());
            assertEquals(4106L, capturedLen.get());
            assertEquals(2, capturedVecLen.get());

            // Non-zero page offset on second page: start = 0xFFFFFFFFFFFF1064, size = 32.
            assertTrue(mappedFile.isLoaded(4196, 32));
            assertEquals(0xFFFFFFFFFFFF1000L, capturedAddr.get());
            assertEquals(132L, capturedLen.get());
            assertEquals(1, capturedVecLen.get());
        } finally {
            assertTrue(mappedFile.destroy(0));
        }
    }

    @Test
    public void testIsLoadedChunksLargeRangeAndShortCircuits() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        final int fakePageSize = 4096;
        final int totalFilePages = DefaultMappedFile.MINCORE_CHUNK_PAGES * 2 + 5;
        final int fileSize = fakePageSize * totalFilePages;
        final long fakeBaseAddr = 0x200000000L;
        File mappedFilePath = new File(path, "00000000000000012288");

        final List<long[]> calls = new ArrayList<>();
        // Modes: 0 = all resident (trailing vec[3] zeroed to ensure only chunkPages checked),
        //        1 = short-circuit on page 0 of first chunk,
        //        2 = cold last page (index 2) in trailing partial chunk.
        final AtomicInteger mode = new AtomicInteger(0);

        DefaultMappedFile mappedFile = new DefaultMappedFile(mappedFilePath.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int getPageSize() {
                return fakePageSize;
            }

            @Override
            long directBufferAddress(MappedByteBuffer mbb) {
                return fakeBaseAddr;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                int callIndex = calls.size();
                calls.add(new long[] {alignedAddr, alignedLength, vec.length});
                Arrays.fill(vec, (byte) 1);
                if (mode.get() == 0 && callIndex == 2) {
                    // Trailing chunk has 3 pages; mark byte 3 as 0 to confirm it is ignored.
                    vec[3] = 0;
                } else if (mode.get() == 1 && callIndex == 0) {
                    vec[0] = 0;
                } else if (mode.get() == 2 && callIndex == 2) {
                    vec[2] = 0;
                }
                return 0;
            }
        };
        try {
            // position = 100, size = 4096 * 2050 + 50 -> alignedLength = 8396950 (2051 pages: 1024 + 1024 + 3).
            int position = 100;
            int size = 4096 * 2050 + 50;

            mode.set(0);
            calls.clear();
            assertTrue(mappedFile.isLoaded(position, size));
            assertEquals(3, calls.size());
            assertEquals(0x200000000L, calls.get(0)[0]);
            assertEquals(4194304L, calls.get(0)[1]);
            assertEquals(DefaultMappedFile.MINCORE_CHUNK_PAGES, calls.get(0)[2]);
            assertEquals(0x200400000L, calls.get(1)[0]);
            assertEquals(4194304L, calls.get(1)[1]);
            assertEquals(DefaultMappedFile.MINCORE_CHUNK_PAGES, calls.get(1)[2]);
            assertEquals(0x200800000L, calls.get(2)[0]);
            assertEquals(8342L, calls.get(2)[1]);
            assertEquals(DefaultMappedFile.MINCORE_CHUNK_PAGES, calls.get(2)[2]);

            // Short-circuit on page 0 of chunk 0: remaining chunks must not be queried.
            mode.set(1);
            calls.clear();
            assertFalse(mappedFile.isLoaded(position, size));
            assertEquals(1, calls.size());
            assertEquals(0x200000000L, calls.get(0)[0]);

            // Cold page in trailing partial chunk must return false after checking all 3 chunks.
            mode.set(2);
            calls.clear();
            assertFalse(mappedFile.isLoaded(position, size));
            assertEquals(3, calls.size());
            assertEquals(0x200800000L, calls.get(2)[0]);
            assertEquals(8342L, calls.get(2)[1]);
        } finally {
            assertTrue(mappedFile.destroy(0));
        }
    }

    @Test
    public void testIsLoadedZeroSizeRespectsBoundsAndLifecycle() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        // Unmapped file (mappedByteBuffer == null) must return false even for size == 0.
        DefaultMappedFile unmappedFile = new DefaultMappedFile();
        assertFalse(unmappedFile.isLoaded(0, 0));
        assertFalse(unmappedFile.isLoaded(0, 16));

        final int fileSize = 8192;
        final AtomicInteger mincoreCalls = new AtomicInteger();
        File mappedFilePath = new File(path, "00000000000000016384");

        DefaultMappedFile mappedFile = new DefaultMappedFile(mappedFilePath.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                mincoreCalls.incrementAndGet();
                return 0;
            }
        };
        try {
            assertTrue(mappedFile.isLoaded(0, 0));
            assertTrue(mappedFile.isLoaded(fileSize / 2, 0));
            assertTrue(mappedFile.isLoaded(fileSize, 0));
            assertFalse(mappedFile.isLoaded(-1, 0));
            assertFalse(mappedFile.isLoaded(fileSize + 1, 0));
            assertEquals(0, mincoreCalls.get());
        } finally {
            assertTrue(mappedFile.destroy(0));
        }

        // Destroyed mapped file must return false for size == 0 without invoking mincore.
        assertFalse(mappedFile.isLoaded(0, 0));
        assertFalse(mappedFile.isLoaded(fileSize, 0));
        assertFalse(mappedFile.isLoaded(0, 16));
        assertEquals(0, mincoreCalls.get());
    }

    @Test
    public void testIsLoadedFailsSafeWhenMincoreFailsOrThrows() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        int pageSize = 4096;
        int fileSize = pageSize * 2;
        final AtomicBoolean lastErrorCalled = new AtomicBoolean(false);

        File file1 = new File(path, "00000000000000024576");
        DefaultMappedFile errorMappedFile = new DefaultMappedFile(file1.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                return -1;
            }

            @Override
            int getLastError() {
                lastErrorCalled.set(true);
                return 12;
            }
        };
        try {
            assertFalse(errorMappedFile.isLoaded(0, 64));
            assertTrue(lastErrorCalled.get());
        } finally {
            assertTrue(errorMappedFile.destroy(0));
        }

        File file2 = new File(path, "00000000000000032768");
        DefaultMappedFile throwingMappedFile = new DefaultMappedFile(file2.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                throw new RuntimeException("simulated mincore failure");
            }
        };
        try {
            assertFalse(throwingMappedFile.isLoaded(0, 64));
        } finally {
            assertTrue(throwingMappedFile.destroy(0));
        }
    }
}
