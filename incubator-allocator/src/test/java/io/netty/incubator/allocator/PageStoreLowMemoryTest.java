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
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.SystemPropertyUtil;
import jdk.jfr.consumer.RecordedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.BufferChecks.overlaps;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Low-memory mode, which is read when the class loads: these tests run in the {@code test-low-memory} executions of
 * the module, with {@code disableThreadLocalMagazinesOnLowMemory} at its default and set to false, and are skipped
 * elsewhere. Those that need mapped regions run in {@code test-low-memory-mmap} and
 * {@code test-low-memory-thread-local-heaps-mmap}, where mmap(2) is linked.
 */
@Isolated("A recording takes the page store events of every thread")
class PageStoreLowMemoryTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @TempDir
    Path dir;

    @BeforeEach
    void onlyInALowMemoryExecution() {
        assumeTrue(Boolean.getBoolean("pagestore.test.lowMemoryExecution"),
                "runs in the test-low-memory executions only");
        assertTrue(AdaptivePoolingAllocator.IS_LOW_MEM, "the execution sets io.netty.allocator.pagestore.lowMemory");
    }

    /** A FastThreadLocalThread allocates from a heap of its own only when the property keeps per-thread heaps. */
    @Test
    @EnabledForJreRange(min = JRE.JAVA_11)
    void aFastThreadLocalThreadHasAHeapOfItsOwnOnlyWhenThePropertyKeepsIt() throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        boolean kept = !SystemPropertyUtil.getBoolean(
                "io.netty.allocator.pagestore.disableThreadLocalMagazinesOnLowMemory", true);
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
            Thread owner = jfr.runOnThread(true, () -> alloc.directBuffer(1024).release());
            jfr.stop();
            List<RecordedEvent> allocated = jfr.eventsOf(AllocateBufferEvent.NAME, owner);
            assertEquals(1, allocated.size());
            assertTrue(allocated.get(0).getBoolean("chunkPooled"));
            assertEquals(kept, allocated.get(0).getBoolean("chunkThreadLocal"));
        }
    }

    /** Only the size classes up to 16896 bytes are pooled: one byte more is a buffer of its own, of its exact size. */
    @Test
    void aBufferAboveTheLowMemorySizeClassesIsAllocatedOnItsOwn() {
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        ByteBuf own = alloc.directBuffer(16897);
        try {
            assertEquals(16897, alloc.usedDirectMemory());
        } finally {
            own.release();
        }
        assertEquals(0, alloc.usedDirectMemory());
        ByteBuf pooled = alloc.directBuffer(16896);
        try {
            assertEquals(Geometry.DEFAULTS.direct.segmentSize, alloc.usedDirectMemory(), "a region of one segment");
        } finally {
            pooled.release();
        }
    }

    private AdaptiveByteBufAllocator mappedAllocator() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        return newAllocator(closer, ticker, Geometry.DEFAULTS, mmapWhereLinked());
    }

    /**
     * With mapped regions, a buffer one byte above the largest a heap pools (256 KiB) is a span of the store: the
     * allocator holds whole slices of it, not its size; released, the slices stay until the purge delay passed and an
     * allocation runs the purge, which gives all of them back, and a purge event covers the buffer.
     */
    @Test
    void aBufferAboveTheThresholdIsSlicesOfTheStoreThatItsPurgeGivesBack() throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        int size = AdaptivePoolingAllocator.MAX_POOLED_BUF_SIZE + 1;
        assertStoreServesAndPurges(size, roundUp(size, Geometry.DEFAULTS.direct.sliceSize));
    }

    /**
     * The same for a FastThreadLocalThread, whichever it is served by: a heap of its own where the property keeps
     * them, a stripe where it does not, which the buffer's event says.
     */
    @Test
    @EnabledForJreRange(min = JRE.JAVA_11)
    void aFastThreadLocalThreadIsServedByTheStoreAboveTheThresholdToo() throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        final int size = AdaptivePoolingAllocator.MAX_POOLED_BUF_SIZE + 1;
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = mappedAllocator();
            Thread owner = jfr.runOnThread(true, () -> {
                ByteBuf buf = alloc.directBuffer(size);
                try {
                    assertEquals(roundUp(size, Geometry.DEFAULTS.direct.sliceSize), alloc.usedDirectMemory());
                } finally {
                    buf.release();
                }
            });
            jfr.stop();
            List<RecordedEvent> allocated = jfr.eventsOf(AllocateBufferEvent.NAME, owner);
            assertEquals(1, allocated.size());
            assertEquals(AdaptivePoolingAllocator.THREAD_LOCAL_HEAPS, allocated.get(0).getBoolean("chunkThreadLocal"),
                    "the buffer's span is of a heap of its own where the property keeps them");
        }
    }

    /** Above a segment, whole segments of the store: two for one byte more than a segment, given back by the purge. */
    @Test
    void aBufferAboveASegmentIsWholeSegmentsOfTheStoreThatItsPurgeGivesBack() throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        assertStoreServesAndPurges(segment + 1, 2 * segment);
    }

    private static int roundUp(int size, int multiple) {
        return (size + multiple - 1) / multiple * multiple;
    }

    private void assertStoreServesAndPurges(int size, int held) throws Exception {
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = mappedAllocator();
            ByteBuf buf = alloc.directBuffer(size);
            long address = buf.memoryAddress();
            try {
                assertEquals(held, alloc.usedDirectMemory(), "the slices of the buffer");
            } finally {
                buf.release();
            }
            assertEquals(held, alloc.usedDirectMemory(), "kept until the purge delay passed");
            ticker.advance(2, TimeUnit.HOURS);
            // An allocation of its own: it passes through no heap, and runs the purge.
            alloc.directBuffer(AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS + 1).release();
            assertEquals(0, alloc.usedDirectMemory(), "the purge gave the slices back");
            jfr.stop();
            long covered = 0;
            for (RecordedEvent purge : jfr.events(PageStorePurgeEvent.NAME)) {
                if (overlaps(purge.getLong("address"), purge.getLong("length"), address, size)) {
                    covered += Math.min(purge.getLong("address") + purge.getLong("length"), address + size)
                            - Math.max(purge.getLong("address"), address);
                }
            }
            assertEquals(size, covered, "the purge events cover the buffer");
        }
    }

    /**
     * Above the size classes, up to the largest a heap pools, a buffer is an allocation of the OS allocator of its
     * exact size, credited when it is released, with mapped regions as well.
     */
    @Test
    void aBufferUpToTheThresholdIsOfItsExactSizeWithMappedRegionsToo() {
        AdaptiveByteBufAllocator alloc = mappedAllocator();
        for (int size : new int[] {AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS + 1,
                AdaptivePoolingAllocator.MAX_POOLED_BUF_SIZE}) {
            ByteBuf own = alloc.directBuffer(size);
            try {
                assertEquals(size, alloc.usedDirectMemory());
            } finally {
                own.release();
            }
            assertEquals(0, alloc.usedDirectMemory());
        }
    }

    /**
     * Without mapped regions every size above the size classes is of its exact size, the sizes the store serves with
     * them included: with one-segment regions, and once a failed mapping made the regions one segment each.
     */
    @Test
    void withoutMappedRegionsEverySizeAboveTheSizeClassesIsOfItsExactSize() {
        int[] sizes = {AdaptivePoolingAllocator.MAX_POOLED_BUF_SIZE + 1,
                Geometry.DEFAULTS.direct.segmentSize + 1};
        AdaptiveByteBufAllocator oneSegment = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        for (int size : sizes) {
            ByteBuf own = oneSegment.directBuffer(size);
            assertEquals(size, oneSegment.usedDirectMemory());
            own.release();
        }
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        AdaptiveByteBufAllocator failed = newAllocator(closer, ticker, Geometry.DEFAULTS, a -> {
            HookedRegionSource hooked = new HookedRegionSource(a);
            hooked.failNextMap();
            return hooked;
        });
        // The first region fails to map: from here on the store has regions of one segment.
        failed.directBuffer(1024).release();
        long held = failed.usedDirectMemory();
        for (int size : sizes) {
            ByteBuf own = failed.directBuffer(size);
            assertEquals(held + size, failed.usedDirectMemory());
            own.release();
            assertEquals(held, failed.usedDirectMemory());
        }
    }

    /**
     * Buffers above the size classes pass through no heap, and run the store's purge themselves: with three segments of
     * 1 KiB buffers released, allocating only buffers of 16897 bytes while the clock moves gives idle segments back.
     */
    @Test
    void buffersAboveTheSizeClassesAloneGiveIdleSegmentsBack() {
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        SizeClassTable table = new SizeClassTable(config);
        int index = SizeClassTable.sizeClassIndex(1024);
        int count = 3 * table.slots[index] * (config.slicesPerSegment() / table.chunkSlices[index]);
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        for (int i = 0; i < count; i++) {
            live.add(alloc.directBuffer(1024));
        }
        releaseAll(live);
        long released = alloc.usedDirectMemory();
        useUntilQuiet(alloc, ticker, () -> alloc.directBuffer(16897).release());
        assertTrue(alloc.usedDirectMemory() < released, "no idle segment was given back: " + released);
    }
}
