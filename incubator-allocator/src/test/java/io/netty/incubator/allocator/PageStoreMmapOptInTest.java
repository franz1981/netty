/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.incubator.allocator;

import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The public constructor without the mmap property, with it, and with it but no regions: one execution each.
 * Also: mapped regions refuse huge pages.
 */
public class PageStoreMmapOptInTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();

    static final Path SMAPS = Paths.get("/proc/self/smaps");
    private static final boolean NATIVE_ACCESS = Boolean.getBoolean("pagestore.test.nativeAccess")
            && "linux".equals(PlatformDependent.normalizedOs())
            && ("x86_64".equals(PlatformDependent.normalizedArch())
            || "aarch_64".equals(PlatformDependent.normalizedArch()));

    /** A region is then one segment, so a direct buffer above one has no run to take: freed with its release. */
    @Test
    void withoutMappedRegionsABufferAboveASegmentIsFreedWithItsRelease() {
        assumeTrue(!PageStoreConfig.MMAP || PageStoreConfig.SEGMENT_REGION_SIZE_BYTES == 0,
                "this execution has mapped regions");
        if (!PageStoreConfig.MMAP && NATIVE_ACCESS) {
            assertTrue(LinuxMmapLinker.isAvailable(), "this execution has native access: mmap(2) would link");
        }
        AdaptiveByteBufAllocator allocator = closer.add(new AdaptiveByteBufAllocator(true, false));
        int size = PageStoreConfig.SEGMENT_SIZE_BYTES + 1;
        ByteBuf buf = allocator.directBuffer(size);
        assertTrue(allocator.usedDirectMemory() >= size);
        buf.release();
        assertEquals(0, allocator.usedDirectMemory());
    }

    /** It takes consecutive segments of a region, and they go back with the purge, not with the release. */
    @Test
    void withMappedRegionsABufferAboveASegmentStaysHeldUntilThePurge() {
        assumeTrue(PageStoreConfig.MMAP && PageStoreConfig.SEGMENT_REGION_SIZE_BYTES > 0,
                "this execution has no mapped regions");
        if (NATIVE_ACCESS) {
            assertTrue(LinuxMmapLinker.isAvailable(), "this execution has native access: mmap(2) must link");
        }
        assumeTrue(LinuxMmapLinker.isAvailable(), "mmap(2) regions are not available here");
        AdaptiveByteBufAllocator allocator = closer.add(new AdaptiveByteBufAllocator(true, false));
        int size = PageStoreConfig.SEGMENT_SIZE_BYTES + 1;
        ByteBuf buf = allocator.directBuffer(size);
        long held = allocator.usedDirectMemory();
        assertTrue(held >= size);
        buf.release();
        assertEquals(held, allocator.usedDirectMemory());
    }

    @Test
    void mappedRegionsRefuseHugePages() throws IOException {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        assumeTrue(Files.isDirectory(Paths.get("/sys/kernel/mm/transparent_hugepage")), "a kernel without huge pages");
        assumeTrue(Files.isReadable(SMAPS), "no readable /proc/self/smaps");
        AdaptiveByteBufAllocator allocator = PageStoreAllocators.newAllocator(closer, Ticker.newMockTicker(),
                PageStoreAllocators.Geometry.SMALL_REGIONS, mmapWhereLinked());
        // A whole region: two segments.
        ByteBuf buf = allocator.directBuffer(2 * PageStoreConfig.SEGMENT_SIZE_BYTES);
        try {
            assertTrue(everyMappingHas("nh", buf.memoryAddress(), buf.capacity()), "a mapping without the nh flag");
        } finally {
            buf.release();
        }
    }

    /** The kernel rejects an unaligned address, as one without huge pages rejects every address. */
    @Test
    void aKernelThatRejectsTheRefusalIsNoFailure() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        LinuxMmapLinker.madviseNoHugePage(1, 1);
    }

    /**
     * Whether the range has mappings and each has {@code flag} in its {@code VmFlags}: {@code nh} once
     * {@code madvise(MADV_NOHUGEPAGE)} was accepted, {@code hg} once {@code MADV_HUGEPAGE} was,
     * {@code nr} for {@code MAP_NORESERVE}.
     */
    static boolean everyMappingHas(String flag, long address, long length) throws IOException {
        boolean inRange = false;
        boolean has = false;
        // A mapping is a "start-end ..." line followed by its fields, VmFlags the one read here.
        for (String line : Files.readAllLines(SMAPS, StandardCharsets.ISO_8859_1)) {
            String first = line.substring(0, line.indexOf(' '));
            int dash = first.indexOf('-');
            if (dash > 0) {
                long start = Long.parseUnsignedLong(first.substring(0, dash), 16);
                long end = Long.parseUnsignedLong(first.substring(dash + 1), 16);
                inRange = BufferChecks.overlaps(start, end - start, address, length);
            } else if (inRange && line.startsWith("VmFlags:")) {
                has = line.contains(" " + flag);
                if (!has) {
                    return false;
                }
            }
        }
        return has;
    }
}
