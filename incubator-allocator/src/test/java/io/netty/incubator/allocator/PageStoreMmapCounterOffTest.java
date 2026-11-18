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
import io.netty.incubator.allocator.PageStoreAllocators.Geometry;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreConfig.SLICE_SIZE_BYTES;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

final class PageStoreMmapCounterOffTest {
    private static final Geometry GEOMETRY = Geometry.EIGHT_SEGMENTS_OF_64_SLICES;
    private static final int RUN = GEOMETRY.direct.regionSize;

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();

    @BeforeEach
    void mappedWithTheCounterOffAndTheJdkLimitBelowARun() {
        assumeTrue(Boolean.getBoolean("pagestore.test.mmapCounterOff"), "not a counter-off mmap execution");
        assertEquals(-1L, PlatformDependent.usedDirectMemory(), "Netty's direct memory counter is on");
        assertTrue(PageStoreConfig.MMAP, "the execution does not opt in to mmap regions");
        assertTrue(MmapRegionSource.isAvailable(), "the execution does not link mmap(2)");
        assertTrue(PlatformDependent.maxDirectMemory() < RUN, "the JDK's limit does not refuse a run");
    }

    @Test
    void thePublicAllocatorMapsAndCountsItsMemory() {
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator(true, false));
        ByteBuf run = allocateOrFail(alloc, RUN);
        stamp(run, 1);
        verify(run, 1);
        ByteBuf small = alloc.directBuffer(1024, 1024);
        assertEquals(RUN + SLICE_SIZE_BYTES, alloc.usedDirectMemory(), "the small buffer is not one mapped slice");
        run.release();
        assertEquals(SLICE_SIZE_BYTES, alloc.usedDirectMemory(), "the release did not purge the run");
        small.release();
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory(), "closing left the slice counted");
    }

    @Test
    void theSourceMapsPurgesAndUnmapsTheRun() {
        AtomicInteger maps = new AtomicInteger();
        AtomicReference<HookedRegionSource> source = new AtomicReference<HookedRegionSource>();
        AdaptiveByteBufAllocator alloc = newAllocator(closer, Ticker.newMockTicker(), GEOMETRY, a -> {
            source.set(new HookedRegionSource(a));
            source.get().onMap(maps::incrementAndGet);
            return source.get();
        });
        ByteBuf run = allocateOrFail(alloc, RUN);
        long base = run.memoryAddress();
        stamp(run, 2);
        verify(run, 2);
        assertEquals(1, maps.get(), "the run is not in one mapped region");
        run.release();
        assertArrayEquals(new long[][] {{base, RUN}}, source.get().purged(), "the release did not purge the run");
        assertEquals(0, alloc.usedDirectMemory(), "the purge left the run counted");
        alloc.close();
        assertArrayEquals(new long[][] {{base, RUN}}, source.get().unmapped(), "the close did not unmap the region");
    }

    /** The buffer, or an {@link AssertionError}: an {@link OutOfMemoryError} would end the whole JUnit run. */
    private static ByteBuf allocateOrFail(AdaptiveByteBufAllocator alloc, int size) {
        try {
            return alloc.directBuffer(size);
        } catch (OutOfMemoryError e) {
            throw new AssertionError("a direct memory limit refused the run", e);
        }
    }
}
