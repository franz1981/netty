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

import io.netty.util.internal.SystemPropertyUtil;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.util.concurrent.TimeUnit;

/** Immutable geometry of one {@link PageStore}: slice, segment, region, purge delay. */
final class PageStoreConfig {
    private static final InternalLogger logger = InternalLoggerFactory.getInstance(PageStoreConfig.class);
    static final int SLICE_SIZE_BYTES = 64 * 1024;
    /** One bit per slice in a segment's bitmap. */
    private static final int MAX_SEGMENT_SIZE_BYTES = Long.SIZE * SLICE_SIZE_BYTES;
    /** Room for the largest size class (3 slices) with some to spare. */
    private static final int MIN_SEGMENT_SIZE_BYTES = 1024 * 1024;
    /** {@code io.netty.allocator.pagestore.segmentSize}: the segment size, a multiple of the region alignment. */
    static final int SEGMENT_SIZE_BYTES = clampSegmentSize(SystemPropertyUtil.getInt(
            "io.netty.allocator.pagestore.segmentSize",
            AdaptivePoolingAllocator.IS_LOW_MEM ? 2 * 1024 * 1024 : MAX_SEGMENT_SIZE_BYTES));
    /** A direct allocator's regions start at a multiple of 2 MiB, so a THP-enabled kernel can back them whole. */
    static final int REGION_ALIGNMENT_BYTES = 2 * 1024 * 1024;
    /** {@code io.netty.allocator.pagestore.mmap}: cut direct segments from {@code mmap(2)} regions; default false. */
    static final boolean MMAP = SystemPropertyUtil.getBoolean("io.netty.allocator.pagestore.mmap", false);
    /** {@code io.netty.allocator.pagestore.segmentRegionSize}: size of the {@code mmap} regions; 0: {@code malloc}. */
    static final int SEGMENT_REGION_SIZE_BYTES = clampRegionSize(SystemPropertyUtil.getInt(
            "io.netty.allocator.pagestore.segmentRegionSize", defaultRegionSize(SEGMENT_SIZE_BYTES)),
            SEGMENT_SIZE_BYTES);

    /** {@code io.netty.allocator.pagestore.segmentPurgeDelay}: ms a free slice waits before a purge. */
    private static final long PURGE_DELAY_MILLIS = clampPurgeDelayMillis(
            SystemPropertyUtil.getLong("io.netty.allocator.pagestore.segmentPurgeDelay", 4000));

    /** The fewest slices of a heap allocator's segment: one buffer of the largest size class takes 3. */
    private static final int MIN_HEAP_SEGMENT_SLICES = 3;

    /**
     * {@code io.netty.allocator.pagestore.heapSegmentSize}: the heap allocator's segment size. One slice under the
     * direct segment, so a segment does not fill its G1 regions whole (more copied young).
     */
    static final int HEAP_SEGMENT_SIZE_BYTES = clampHeapSegmentSize(SystemPropertyUtil.getInt(
            "io.netty.allocator.pagestore.heapSegmentSize", SEGMENT_SIZE_BYTES - SLICE_SIZE_BYTES));

    static {
        logEffective("segmentSize", SEGMENT_SIZE_BYTES);
        logEffective("segmentRegionSize", SEGMENT_REGION_SIZE_BYTES);
        logEffective("heapSegmentSize", HEAP_SEGMENT_SIZE_BYTES);
        logEffective("segmentPurgeDelay", PURGE_DELAY_MILLIS);
    }

    // logs the value in use, and warns if the property was set and then rounded or clamped
    private static void logEffective(String name, long effective) {
        String property = "io.netty.allocator.pagestore." + name;
        logger.debug("-D{}: {}", property, effective);
        String set = SystemPropertyUtil.get(property);
        if (set == null) {
            return;
        }
        long asked;
        try {
            asked = Long.parseLong(set.trim());
        } catch (NumberFormatException e) {
            return;
        }
        if (asked != effective) {
            logger.warn("-D{}={} was changed to {}", property, set, effective);
        }
    }

    private static long clamp(long value, long min, long max) {
        return Math.max(min, Math.min(max, value));
    }

    private static long round(long value, long unit) {
        return Math.round((double) value / unit) * unit;
    }

    static long clampPurgeDelayMillis(long millis) {
        return clamp(millis, 10, 600000);
    }

    static int defaultRegionSize(int segmentSize) {
        return Long.SIZE * segmentSize;
    }

    static int clampRegionSize(int size, int segmentSize) {
        if (size == 0) {
            return 0;
        }
        return (int) clamp(round(size, segmentSize), 2L * segmentSize, (long) Long.SIZE * segmentSize);
    }

    static int clampSegmentSize(int size) {
        long min = (MIN_SEGMENT_SIZE_BYTES + REGION_ALIGNMENT_BYTES - 1) / REGION_ALIGNMENT_BYTES
                * (long) REGION_ALIGNMENT_BYTES;
        long max = MAX_SEGMENT_SIZE_BYTES / REGION_ALIGNMENT_BYTES * (long) REGION_ALIGNMENT_BYTES;
        return (int) clamp(round(size, REGION_ALIGNMENT_BYTES), min, max);
    }

    static int clampHeapSegmentSize(int size) {
        return (int) clamp(size / SLICE_SIZE_BYTES, MIN_HEAP_SEGMENT_SLICES, Long.SIZE) * SLICE_SIZE_BYTES;
    }

    final int segmentSize;
    final int sliceSize;
    /** {@code numberOfTrailingZeros(sliceSize)}: a byte offset to a slice index without a division. */
    final int sliceShift;
    final long purgeDelayNanos;
    final long purgeCheckNanos;
    /** 2 to {@link Long#SIZE} segments if mapped, else {@link #mallocRegionSize}. */
    final int regionSize;
    final int regionAlignment;
    /** Size of a {@code malloc}'d region of one segment; 0: none. */
    final int mallocRegionSize;

    PageStoreConfig(int segmentSize, int sliceSize, long purgeDelayNanos, int regionSize, int regionAlignment) {
        this(segmentSize, sliceSize, purgeDelayNanos, regionSize, regionAlignment, 0);
    }

    PageStoreConfig(int segmentSize, int sliceSize, long purgeDelayNanos, int regionSize, int regionAlignment,
                    int mallocRegionSize) {
        if (sliceSize <= 0) {
            throw new IllegalArgumentException("sliceSize: " + sliceSize);
        }
        if (segmentSize <= 0 || segmentSize % sliceSize != 0 || segmentSize / sliceSize > Long.SIZE) {
            throw new IllegalArgumentException("segmentSize " + segmentSize + " is not 1 to " + Long.SIZE
                    + " slices of " + sliceSize);
        }
        if (purgeDelayNanos <= 0) {
            throw new IllegalArgumentException("purgeDelayNanos: " + purgeDelayNanos);
        }
        assert (sliceSize & sliceSize - 1) == 0 : "slices of a power of two";
        this.segmentSize = segmentSize;
        this.sliceSize = sliceSize;
        sliceShift = Integer.numberOfTrailingZeros(sliceSize);
        this.purgeDelayNanos = purgeDelayNanos;
        purgeCheckNanos = Math.max(1, purgeDelayNanos >>> 2);
        // a region of one segment is a malloc'd one; mmap'd ones hold 2 or more
        int minSegments = mallocRegionSize != 0 && regionSize == mallocRegionSize ? 1 : 2;
        if (regionSize != 0 && (regionSize < 0 || regionSize % segmentSize != 0
                || regionSize / segmentSize < minSegments || regionSize / segmentSize > Long.SIZE)) {
            throw new IllegalArgumentException("regionSize " + regionSize + " is not 0 nor " + minSegments + " to "
                    + Long.SIZE + " segments of " + segmentSize);
        }
        if (regionAlignment < 0 || (regionAlignment & regionAlignment - 1) != 0) {
            throw new IllegalArgumentException("regionAlignment: " + regionAlignment);
        }
        if (regionSize != 0 && regionAlignment != 0 && segmentSize % regionAlignment != 0) {
            throw new IllegalArgumentException("segments of " + segmentSize + " would not start on "
                    + regionAlignment + " boundaries of their region");
        }
        this.regionSize = regionSize;
        this.regionAlignment = regionAlignment;
        if (mallocRegionSize != 0 && mallocRegionSize != segmentSize) {
            throw new IllegalArgumentException("mallocRegionSize " + mallocRegionSize + " is not 0 nor one segment of "
                    + segmentSize);
        }
        this.mallocRegionSize = mallocRegionSize;
    }

    /** After mapping failed: {@code malloc}'d one-segment regions at libc's alignment. */
    PageStoreConfig withMallocRegions() {
        return new PageStoreConfig(segmentSize, sliceSize, purgeDelayNanos, mallocRegionSize, 0, mallocRegionSize);
    }

    static PageStoreConfig heapDefaults() {
        return new PageStoreConfig(HEAP_SEGMENT_SIZE_BYTES, SLICE_SIZE_BYTES,
                TimeUnit.MILLISECONDS.toNanos(PURGE_DELAY_MILLIS), 0, 0, HEAP_SEGMENT_SIZE_BYTES);
    }

    static PageStoreConfig directDefaults() {
        return new PageStoreConfig(SEGMENT_SIZE_BYTES, SLICE_SIZE_BYTES,
                TimeUnit.MILLISECONDS.toNanos(PURGE_DELAY_MILLIS), SEGMENT_REGION_SIZE_BYTES, REGION_ALIGNMENT_BYTES,
                SEGMENT_SIZE_BYTES);
    }

    int segmentsPerRegion() {
        return regionSize / segmentSize;
    }

    int slicesPerSegment() {
        return segmentSize / sliceSize;
    }
}
