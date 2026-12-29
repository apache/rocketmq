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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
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
            assertFalse(mappedFile.isLoaded(-1, 16));
            assertFalse(mappedFile.isLoaded(0, -1));
            assertFalse(mappedFile.isLoaded(fileSize, 1));
            assertFalse(mappedFile.isLoaded(fileSize - 8, 16));
        } finally {
            assertTrue(mappedFile.destroy(0));
        }

        // Destroyed mapped file must fail safe to false.
        assertFalse(mappedFile.isLoaded(0, 16));
    }

    @Test
    public void testIsLoadedAlignsCrossPageRangeAndChecksAllPages() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        final int fakePageSize = 4096;
        final int fileSize = fakePageSize * 4;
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
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                capturedAddr.set(alignedAddr);
                capturedLen.set(alignedLength);
                capturedVecLen.set(vec.length);
                byte[] src = responseVec.get();
                System.arraycopy(src, 0, vec, 0, Math.min(src.length, vec.length));
                return 0;
            }

            @Override
            int getPageSize() {
                return fakePageSize;
            }
        };
        try {
            long baseAddr = mappedFile.directBufferAddress(mappedFile.getMappedByteBuffer());
            long position = fakePageSize - 10;
            int size = 20;

            assertTrue(mappedFile.isLoaded(position, size));

            long expectedStart = baseAddr + position;
            long expectedOffset = Long.remainderUnsigned(expectedStart, fakePageSize);
            assertEquals(expectedStart - expectedOffset, capturedAddr.get());
            assertEquals(expectedOffset + size, capturedLen.get());
            assertEquals(2, capturedVecLen.get());

            // Partial residency (first page resident, second page absent) must return false.
            responseVec.set(new byte[] {1, 0});
            assertFalse(mappedFile.isLoaded(position, size));

            // Only low bit (0x01) indicates residency; upper bits must be ignored.
            responseVec.set(new byte[] {(byte) 0x03, (byte) 0x02});
            assertFalse(mappedFile.isLoaded(position, size));
            responseVec.set(new byte[] {(byte) 0x03, (byte) 0x05});
            assertTrue(mappedFile.isLoaded(position, size));

            // Edge cases: zero length, negative inputs, and out-of-bounds ranges.
            assertTrue(mappedFile.isLoaded(0, 0));
            assertTrue(mappedFile.isLoaded(fileSize, 0));
            assertFalse(mappedFile.isLoaded(-1, 16));
            assertFalse(mappedFile.isLoaded(0, -1));
            assertFalse(mappedFile.isLoaded(fileSize, 1));
            assertFalse(mappedFile.isLoaded(fileSize - 8, 16));
        } finally {
            assertTrue(mappedFile.destroy(0));
        }

        // Destroyed mapped file must fail safe to false.
        assertFalse(mappedFile.isLoaded(0, 16));
    }

    @Test
    public void testIsLoadedFailsSafeWhenMincoreFailsOrThrows() throws IOException {
        Assume.assumeFalse(SystemUtils.IS_OS_WINDOWS);

        int pageSize = 4096;
        int fileSize = pageSize * 2;

        File file1 = new File(path, "00000000000000008192");
        DefaultMappedFile errorMappedFile = new DefaultMappedFile(file1.getAbsolutePath(), fileSize) {
            @Override
            boolean isMincoreAvailable() {
                return true;
            }

            @Override
            int mincore(long alignedAddr, long alignedLength, byte[] vec) {
                return -1;
            }
        };
        try {
            assertFalse(errorMappedFile.isLoaded(0, 64));
        } finally {
            assertTrue(errorMappedFile.destroy(0));
        }

        File file2 = new File(path, "00000000000000016384");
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
