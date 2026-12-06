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
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static io.netty.incubator.allocator.PageStoreConfig.REGION_ALIGNMENT_BYTES;
import static io.netty.incubator.allocator.PageStoreConfig.SEGMENT_REGION_SIZE_BYTES;
import static io.netty.incubator.allocator.PageStoreConfig.SEGMENT_SIZE_BYTES;
import static io.netty.incubator.allocator.PageStoreConfig.SLICE_SIZE_BYTES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The allocators the page store tests build: the public type, with the two configurations of a {@link Geometry}, a
 * purge delay of one hour, a {@link MockTicker} as the clock, and the source of the mmap regions the test picks. The
 * clock moves only when a test advances it: a purge happens when a test advances it past the delay and allocates.
 */
final class PageStoreAllocators {
    static final long PURGE_DELAY_NANOS = TimeUnit.HOURS.toNanos(1);
    /** What each step of {@link #useUntilQuiet} moves the clock by. */
    private static final long STEP_NANOS = TimeUnit.HOURS.toNanos(2);
    /** How long the clock must move with nothing given back for {@link #useUntilQuiet} to return: 24 purge delays. */
    private static final long QUIET_NANOS = 24 * PURGE_DELAY_NANOS;
    /** How many buffers of {@link #POOLED_BUFFER_SIZE} one step of {@link #pooledBuffers} takes and releases. */
    private static final int POOLED_BUFFERS_PER_STEP = 256;
    /** A class of a larger page kind than 1 KiB's: 16896 bytes in low-memory mode, which pools nothing larger. */
    static final int POOLED_BUFFER_SIZE =
            AdaptivePoolingAllocator.IS_LOW_MEM ? AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS : 100_000;

    /** The segment and region sizes of the direct allocator and the segment size of the heap one. */
    enum Geometry {
        /** The sizes the system properties give. */
        DEFAULTS(SEGMENT_SIZE_BYTES, SEGMENT_REGION_SIZE_BYTES, PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES),
        /** Segments of 2 MiB, the least a segment can be, and the heap segments that follow from them. */
        TWO_MIB_SEGMENTS(2 * 1024 * 1024, PageStoreConfig.defaultRegionSize(2 * 1024 * 1024),
                PageStoreConfig.clampHeapSegmentSize(2 * 1024 * 1024 - SLICE_SIZE_BYTES)),
        /** Regions of 2 segments, the least a mapped region can be: a second region is soon needed. */
        SMALL_REGIONS(SEGMENT_SIZE_BYTES, 2 * SEGMENT_SIZE_BYTES, PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES),
        FOUR_SEGMENT_REGIONS(SEGMENT_SIZE_BYTES, 4 * SEGMENT_SIZE_BYTES, PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES),
        /** Regions of two segments of 64 slices in every mode: a layout a test works out by hand. */
        TWO_SEGMENTS_OF_64_SLICES(Long.SIZE * SLICE_SIZE_BYTES, 2 * Long.SIZE * SLICE_SIZE_BYTES,
                PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES),
        EIGHT_SEGMENTS_OF_64_SLICES(Long.SIZE * SLICE_SIZE_BYTES, 8 * Long.SIZE * SLICE_SIZE_BYTES,
                PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES);

        final PageStoreConfig direct;
        final PageStoreConfig heap;

        Geometry(int directSegment, int directRegion, int heapSegment) {
            direct = new PageStoreConfig(directSegment, SLICE_SIZE_BYTES, PURGE_DELAY_NANOS, directRegion,
                    REGION_ALIGNMENT_BYTES, directSegment);
            heap = new PageStoreConfig(heapSegment, SLICE_SIZE_BYTES, PURGE_DELAY_NANOS, 0, 0, heapSegment);
        }
    }

    /** The memory a test allocates from: direct with {@code malloc}'d regions, direct with mapped ones, or heap. */
    enum Memory {
        DIRECT_MALLOC(true, false),
        DIRECT_MAPPED(true, true),
        HEAP(false, false);

        final boolean direct;
        final boolean mapped;

        Memory(boolean direct, boolean mapped) {
            this.direct = direct;
            this.mapped = mapped;
        }

        PageStoreConfig config() {
            return direct ? Geometry.DEFAULTS.direct : Geometry.DEFAULTS.heap;
        }
    }

    private PageStoreAllocators() {
    }

    /**
     * An allocator that serves the threads without an event loop from heaps of their own too, closed with the test.
     *
     * @param mmap where the direct regions come from, or {@code null} for one-segment regions (see
     *             {@link AdaptiveByteBufAllocator})
     */
    static AdaptiveByteBufAllocator newAllocator(AllocatorCloser closer, Ticker ticker, Geometry geometry,
            Function<? super AdaptiveByteBufAllocator, ? extends MmapRegionSource> mmap) {
        return closer.add(new AdaptiveByteBufAllocator(true, true, geometry.direct, geometry.heap, mmap, ticker));
    }

    /** The public allocator's configuration with heap segments of three slices and the least direct segments. */
    static AdaptiveByteBufAllocator withSmallSegments() {
        int heapSegment = 3 * SLICE_SIZE_BYTES;
        int directSegment = PageStoreConfig.clampSegmentSize(0);
        PageStoreConfig direct = new PageStoreConfig(directSegment, SLICE_SIZE_BYTES,
                PageStoreConfig.directDefaults().purgeDelayNanos, PageStoreConfig.defaultRegionSize(directSegment),
                REGION_ALIGNMENT_BYTES, directSegment);
        PageStoreConfig heap = new PageStoreConfig(heapSegment, SLICE_SIZE_BYTES,
                PageStoreConfig.heapDefaults().purgeDelayNanos, 0, 0, heapSegment);
        return new AdaptiveByteBufAllocator(!PlatformDependent.isExplicitNoPreferDirect(), false, direct, heap,
                mmapWhereLinked(), Ticker.systemTicker());
    }

    /** The mapped regions where the JVM links mmap(2) and the property asks for them, else one-segment regions. */
    static Function<AdaptiveByteBufAllocator, MmapRegionSource> mmapWhereLinked() {
        if (!PageStoreConfig.MMAP || !MmapRegionSource.isAvailable()) {
            return null;
        }
        return MmapRegionSource::new;
    }

    /**
     * An allocator for {@code memory} on the default geometry, closed with the test; skipped where the memory is mapped
     * and the execution does not link mmap(2).
     */
    static AdaptiveByteBufAllocator newAllocator(AllocatorCloser closer, Ticker ticker, Memory memory) {
        if (memory.mapped) {
            assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
            return newAllocator(closer, ticker, Geometry.DEFAULTS, mmapWhereLinked());
        }
        return newAllocator(closer, ticker, Geometry.DEFAULTS, null);
    }

    /**
     * Whether a direct {@link AdaptiveByteBufAllocator} cuts its segments from {@code mmap} regions, and so counts
     * their slices as they are committed rather than a region whole: it does where
     * {@code -Dio.netty.allocator.pagestore.mmap} is set, the defaults have regions and they can be mapped (see its
     * constructor).
     */
    static boolean directRegionsAreMapped() {
        return PageStoreConfig.MMAP && PageStoreConfig.directDefaults().regionSize > 0
                && MmapRegionSource.isAvailable();
    }

    /** The bytes of a chunk of the size class of {@code size} under {@code config}: its page kind's slices. */
    static int chunkSize(int size, PageStoreConfig config) {
        int index = SizeClassTable.sizeClassIndex(size);
        return new SizeClassTable(config).chunkSlices[index] * config.sliceSize;
    }

    /**
     * What it takes for the allocator to give back what is free, whenever it does. The allocator does its housekeeping
     * from its allocation paths only, so time passes for it when the clock moves <em>and</em> a thread allocates: each
     * step moves the clock 2 hours and runs {@code use} on the calling thread, until a whole day of that clock went by
     * with nothing given back. What it uses is the only sign a test has that a step did something, and a step may do
     * work that shows only steps later, so a test cannot see that the allocator is done: it waits far longer than it
     * may take. A day is 24 times the purge delay these tests configure. How many steps that is, and what each one
     * gives back, is the allocator's policy; the cap is only against a loop that does not end.
     *
     * @param ticker the clock the allocator was built with
     * @param use what one step allocates, on the thread whose heap holds the memory to give back: {@link
     * #aWholeSegment}, {@link #aboveASegment} or {@link #pooledBuffers}
     */
    static void useUntilQuiet(AdaptiveByteBufAllocator alloc, MockTicker ticker, Runnable use) {
        long used = alloc.usedDirectMemory() + alloc.usedHeapMemory();
        long quietNanos = 0;
        for (int steps = 0; steps < 1000; steps++) {
            ticker.advance(STEP_NANOS, TimeUnit.NANOSECONDS);
            use.run();
            long after = alloc.usedDirectMemory() + alloc.usedHeapMemory();
            if (after < used) {
                quietNanos = 0;
            } else {
                quietNanos += STEP_NANOS;
                if (quietNanos >= QUIET_NANOS) {
                    return;
                }
            }
            used = after;
        }
        fail("the allocator still gave memory back after 1000 steps");
    }

    /**
     * One buffer of {@code segment} bytes, released. Outside low-memory mode it reaches the decay of the calling
     * thread's heap and the store's purge, and leaves one free segment behind. In low-memory mode it is an allocation
     * of its own: it reaches the store's purge only, and leaves nothing behind.
     */
    static Runnable aWholeSegment(AdaptiveByteBufAllocator alloc, boolean direct, int segment) {
        return () -> (direct ? alloc.directBuffer(segment) : alloc.heapBuffer(segment)).release();
    }

    /**
     * One buffer of {@code segment + 1} bytes, released: reaches the store's purge only, and with one-segment regions
     * leaves nothing behind.
     */
    static Runnable aboveASegment(AdaptiveByteBufAllocator alloc, boolean direct, int segment) {
        return aWholeSegment(alloc, direct, segment + 1);
    }

    /**
     * Buffers of one size class, each released before the next: reach the store's purge and give nothing back to it.
     */
    static Runnable pooledBuffers(AdaptiveByteBufAllocator alloc, boolean direct) {
        return () -> {
            for (int i = 0; i < POOLED_BUFFERS_PER_STEP; i++) {
                (direct ? alloc.directBuffer(POOLED_BUFFER_SIZE) : alloc.heapBuffer(POOLED_BUFFER_SIZE)).release();
            }
        };
    }

    /** How many chunks of the larger page kind a heap keeps empty: the most that fit its kept bytes and its class. */
    static int chunksKept() {
        int chunk = chunkSize(POOLED_BUFFER_SIZE, Geometry.DEFAULTS.direct);
        return Math.min(AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES / chunk,
                AdaptivePoolingAllocator.SizeClassMagazine.KEPT_EMPTY_MAX_CHUNKS);
    }

    /**
     * Sizes of {@code count} classes with one-slice chunks that nothing else here allocates from, the largest first:
     * the chunks a heap keeps empty in all of them fill its kept bytes, at the most a class keeps each.
     */
    static int[] oneSliceClasses(PageStoreConfig config, int count) {
        SizeClassTable table = new SizeClassTable(config);
        int[] sizes = new int[count];
        int found = 0;
        for (int i = SizeClassTable.SIZES_COUNT - 1; i >= 0 && found < count; i--) {
            int size = SizeClassTable.SIZES[i];
            if (table.chunkSlices[i] == 1 && size != 1024 && size != 4096) {
                sizes[found++] = size;
            }
        }
        assertEquals(count, found, "classes with one-slice chunks");
        return sizes;
    }

    /** Buffers of classes nothing else here allocates from fill the bytes a heap keeps empty, all released. */
    static void fillKeptEmptyBytes(AdaptiveByteBufAllocator alloc, Memory kind) {
        PageStoreConfig config = kind.config();
        SizeClassTable table = new SizeClassTable(config);
        int perClass = AdaptivePoolingAllocator.SizeClassMagazine.KEPT_EMPTY_MAX_CHUNKS;
        int classes = AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES / config.sliceSize / perClass;
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        for (int size : oneSliceClasses(config, classes)) {
            int index = SizeClassTable.sizeClassIndex(size);
            for (int i = 0; i < perClass * table.slots[index]; i++) {
                held.add(kind.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size));
            }
        }
        BufferChecks.releaseAll(held);
    }

    /** Buffers of the larger page kind filling exactly the chunks a heap keeps empty, all released. */
    static void keepEmptyChunks(AdaptiveByteBufAllocator alloc) {
        SizeClassTable table = new SizeClassTable(Geometry.DEFAULTS.direct);
        int slots = table.slots[SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE)];
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        for (int i = 0; i < chunksKept() * slots; i++) {
            held.add(alloc.directBuffer(POOLED_BUFFER_SIZE));
        }
        BufferChecks.releaseAll(held);
    }

    /**
     * Allocates buffers of {@code size} until the allocator's used memory has risen {@code segments} times. With
     * {@code malloc}'d regions and with heap regions a rise is one segment added, so the buffer that caused it is in
     * the new segment: it goes to {@code kept}, every other buffer to {@code rest}. Releasing {@code rest} leaves one
     * span in each segment, and the rest of the segment free.
     */
    static void allocateKeepingOnePerSegment(AdaptiveByteBufAllocator alloc, Memory kind, int size, int segments,
            List<ByteBuf> kept, List<ByteBuf> rest) {
        long used = 0;
        for (int i = 0; kept.size() < segments; i++) {
            if (i == 1 << 22) {
                fail("used memory rose " + kept.size() + " times in " + i + " buffers of " + size + " bytes");
            }
            ByteBuf buf = kind.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size);
            long now = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
            (now > used ? kept : rest).add(buf);
            used = now;
        }
    }

    /** {@code count} direct buffers of {@code segment} bytes: a whole segment each. */
    static List<ByteBuf> wholeSegments(AdaptiveByteBufAllocator alloc, int segment, int count) {
        List<ByteBuf> buffers = new ArrayList<ByteBuf>();
        for (int i = 0; i < count; i++) {
            buffers.add(alloc.directBuffer(segment));
        }
        return buffers;
    }

    /**
     * Whether a heap pools a buffer of {@code size} bytes, for a size of at most a segment of the allocator it comes
     * from (above a segment no mode pools it, which this does not check): in low-memory mode only the size classes up
     * to 16896 bytes, so a larger buffer, a whole segment included, is an allocation of its own. With mapped regions
     * low-memory mode also serves the sizes above {@link AdaptivePoolingAllocator#MAX_POOLED_BUF_SIZE} from the
     * store, which this does not report: a test that picks its size with it takes the allocation of its own there, or
     * skips.
     */
    static boolean pooled(int size) {
        return !AdaptivePoolingAllocator.IS_LOW_MEM || size <= AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS;
    }

    /** The tests of buffers a heap pools outside low-memory mode only: spans, whole segments, large classes. */
    static void assumePooled(int size) {
        assumeTrue(pooled(size), "low-memory mode does not pool buffers of " + size + " bytes");
    }

    /** The tests that need the heap of the calling thread: none in low-memory mode unless the property keeps them. */
    static void assumeThreadLocalHeaps() {
        assumeTrue(AdaptivePoolingAllocator.THREAD_LOCAL_HEAPS, "no thread-local heaps in this mode");
    }
}
