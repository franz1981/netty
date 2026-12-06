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
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.OutOfDirectMemoryError;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Netty's direct memory limit of one mapped region, in the execution where this is the only test class. */
@Isolated("Fills Netty's direct memory counter, which concurrent allocations would hit")
final class NettyDirectMemoryLimitTest {
    private static final Geometry GEOMETRY = Geometry.FOUR_SEGMENT_REGIONS;

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @BeforeEach
    void theCounterIsEmptyAndLimitedToOneMappedRegion() {
        assumeTrue(Boolean.getBoolean("pagestore.test.nettyDirectLimit"), "not the Netty-limit execution");
        assertTrue(MmapRegionSource.isAvailable(), "the execution does not link mmap(2)");
        assertEquals(GEOMETRY.direct.regionSize, PlatformDependent.maxDirectMemory(), "the limit is not one region");
        assertEquals(0, PlatformDependent.usedDirectMemory(), "the counter is not empty");
    }

    /** A run whose first segment cannot be charged gives every segment back: the region later serves them all. */
    @Test
    void aRunWhoseFirstSegmentCannotBeChargedGivesEverySegmentBack() {
        int segment = GEOMETRY.direct.segmentSize;
        int fill = GEOMETRY.direct.segmentsPerRegion() * segment - segment / 2;
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, GEOMETRY, MmapRegionSource::new);
        PlatformDependent.incrementMemoryCounter(fill);
        try {
            assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(3 * segment));
            assertEquals(fill, PlatformDependent.usedDirectMemory(), "the refused run left a charge");
        } finally {
            PlatformDependent.decrementMemoryCounter(fill);
        }
        ByteBuf whole = allocateOrFail(alloc, GEOMETRY.direct.regionSize);
        try {
            whole.setLong(0, 1).setLong(whole.capacity() - 8, -1);
            assertEquals(1, whole.getLong(0));
            assertEquals(-1, whole.getLong(whole.capacity() - 8));
        } finally {
            whole.release();
        }
        alloc.close();
        assertEquals(0, PlatformDependent.usedDirectMemory(), "closing left a charge");
    }

    /** The close credits a released segment that is still committed once, also when the unmap throws. */
    @ParameterizedTest(name = "unmap throws: {0}")
    @ValueSource(booleans = {false, true})
    void closingCreditsTheCommittedSegmentOnce(boolean unmapThrows) {
        int segment = GEOMETRY.direct.segmentSize;
        HookedRegionSource[] source = new HookedRegionSource[1];
        AdaptiveByteBufAllocator first = newAllocator(closer, ticker, GEOMETRY, a -> {
            source[0] = new HookedRegionSource(a);
            return source[0];
        });
        allocateOrFail(first, segment).release();
        assertEquals(segment, PlatformDependent.usedDirectMemory(), "the release credited the segment before a purge");
        if (unmapThrows) {
            Error sentinel = new Error("unmapping failed on purpose");
            source[0].failNextUnmap(sentinel);
            assertSame(sentinel, assertThrows(Error.class, first::close), "the close did not throw the unmap's error");
        } else {
            first.close();
        }
        AdaptiveByteBufAllocator second = newAllocator(closer, ticker, GEOMETRY, MmapRegionSource::new);
        ByteBuf limit = allocateOrFail(second, GEOMETRY.direct.regionSize);
        try {
            assertThrows(OutOfDirectMemoryError.class, () -> second.directBuffer(segment).release(),
                    "a segment beyond the limit was charged");
        } finally {
            limit.release();
        }
        second.close();
        assertEquals(0, PlatformDependent.usedDirectMemory(), "closing left a charge");
    }

    /** The buffer, or an {@link AssertionError}: an {@link OutOfMemoryError} would end the whole JUnit run. */
    private static ByteBuf allocateOrFail(AdaptiveByteBufAllocator alloc, int size) {
        try {
            return alloc.directBuffer(size);
        } catch (OutOfDirectMemoryError e) {
            throw new AssertionError("the limit refused a charge with the region's segments free", e);
        }
    }
}
