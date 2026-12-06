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

import java.util.Arrays;

/** The size classes, and per {@link PageStoreConfig} their chunk geometry. Immutable. */
final class SizeClassTable {
    /** A size class's page holds at least this many slots, unless only the largest page kind fits it. */
    private static final int MIN_PAGE_SLOTS = 4;
    /** At most this fraction of a page, as a right shift, stays unused at its end: an eighth. */
    private static final int MAX_PAGE_WASTE_SHIFT = 3;
    /** An exact fit with fewer slots takes the next page kind, for room to colour, unless that is the largest. */
    private static final int MIN_EXACT_FIT_SLOTS = 16;
    /** Colours are this many bytes apart, as a shift: one cache line. */
    private static final int COLOUR_SHIFT = 6;

    /** A quarter of a doubling apart up to 16 KiB, half a doubling above 16896. */
    static final int[] SIZES = {
            32,
            64,
            128,
            256,
            320,
            384,
            448,
            512,
            640, // 512 + 128
            768,
            896,
            1024,
            1152, // 1024 + 128
            1280,
            1536,
            1792,
            2048,
            2304, // 2048 + 256
            2560,
            3072,
            3584,
            4096,
            4352, // 4096 + 256
            5120,
            6144,
            7168,
            8192,
            8704, // 8192 + 512
            10240,
            12288,
            14336,
            16384,
            16896, // 16384 + 512
            24576,
            32768,
            33792, // 32768 + 1024
            49152,
            65536,
            67584, // 65536 + 2048
            98304,
            131072,
            135168, // 131072 + 4096
    };

    static final int SIZES_COUNT = SIZES.length;
    private static final byte[] SIZE_INDEXES = new byte[SIZES[SIZES_COUNT - 1] / 32 + 1];

    static {
        int lastStep = 0;
        for (int i = 0; i < SIZES_COUNT; i++) {
            int sizeClass = SIZES[i];
            //noinspection ConstantValue
            assert (sizeClass & 31) == 0 : "Size class must be a multiple of 32";
            int step = sizeStep(sizeClass);
            Arrays.fill(SIZE_INDEXES, lastStep + 1, step + 1, (byte) i);
            lastStep = step;
        }
    }

    private static int sizeStep(final int size) {
        return size + 31 >> 5;
    }

    /** {@link #SIZES_COUNT} above the largest size class. */
    static int sizeClassIndex(int size) {
        int step = sizeStep(size);
        if (step < SIZE_INDEXES.length) {
            return SIZE_INDEXES[step];
        }
        return SIZES_COUNT;
    }

    /**
     * The span lengths in slices a chunk may have, smallest first: 1; the largest divisor of the segment up to half of
     * it; the largest divisor of that up to an eighth of the segment; the segment itself if none holds the largest size
     * class. Each divides the next and the segment, so chunks of a kind tile a segment with no tail and a free group of
     * a kind is a union of groups of the kinds below. 64 slices: 1, 8, 32; 63: 1, 7, 21; 7: 1, 7.
     */
    private static int[] pageKinds(int segmentSlices, int sliceSize) {
        int[] kinds = new int[4];
        int count = 0;
        kinds[count++] = 1;
        int longer = largestDivisorUpTo(segmentSlices, segmentSlices / 2);
        count = addKind(kinds, count, largestDivisorUpTo(longer, segmentSlices / 8));
        count = addKind(kinds, count, longer);
        if ((long) kinds[count - 1] * sliceSize < SIZES[SIZES_COUNT - 1]) {
            count = addKind(kinds, count, segmentSlices);
        }
        return Arrays.copyOf(kinds, count);
    }

    private static int largestDivisorUpTo(int n, int max) {
        for (int d = max; d > 1; d--) {
            if (n % d == 0) {
                return d;
            }
        }
        return 1;
    }

    private static int addKind(int[] kinds, int count, int kind) {
        if (kind > kinds[count - 1]) {
            kinds[count++] = kind;
        }
        return count;
    }

    /** Smallest kind with {@link #MIN_PAGE_SLOTS} slots and at most an eighth unused, else the largest. */
    private static int pageSlices(int sizeClass, int[] kinds, int sliceSize) {
        for (int kind : kinds) {
            int page = kind * sliceSize;
            int slots = page / sizeClass;
            if (slots >= MIN_PAGE_SLOTS && page - slots * sizeClass <= page >>> MAX_PAGE_WASTE_SHIFT) {
                return kind;
            }
        }
        return kinds[kinds.length - 1];
    }

    /** {@link #pageSlices}, or the next kind for an exact fit of fewer than {@link #MIN_EXACT_FIT_SLOTS} slots. */
    private static int slicesPerChunk(int sizeClass, int[] kinds, int sliceSize) {
        int kind = pageSlices(sizeClass, kinds, sliceSize);
        int k = Arrays.binarySearch(kinds, kind);
        for (;;) {
            int page = kinds[k] * sliceSize;
            int slots = page / sizeClass;
            if (page - slots * sizeClass >= 1 << COLOUR_SHIFT || slots <= 1 || slots >= MIN_EXACT_FIT_SLOTS
                    || k + 2 >= kinds.length) {
                return kinds[k];
            }
            k++;
        }
    }

    /** Those that fit, less one an exact fit gives up for a second colour (not the 32-byte class). */
    private static int slotsPerChunk(int sizeClass, int chunkSize) {
        int slots = chunkSize / sizeClass;
        int room = chunkSize - slots * sizeClass;
        return room < 1 << COLOUR_SHIFT && slots > 1 && room + sizeClass >= 1 << COLOUR_SHIFT ? slots - 1 : slots;
    }

    /** Slab colouring: round robin over the colours {@code room} leaves, 64 bytes apart, {@code maxColours} at most. */
    static int colourOffset(int sequence, int room, int maxColours) {
        int colours = Math.min(maxColours, (room >>> COLOUR_SHIFT) + 1);
        return colours == 1 ? 0 : (sequence & Integer.MAX_VALUE) % colours << COLOUR_SHIFT;
    }

    final int[] pageKinds;
    final int[] chunkSlices;
    final int[] slots;
    /** Per size class: the unused tail of its chunk, where {@link #colourOffset} rotates. */
    final int[] room;

    SizeClassTable(PageStoreConfig config) {
        pageKinds = pageKinds(config.slicesPerSegment(), config.sliceSize);
        chunkSlices = new int[SIZES_COUNT];
        slots = new int[SIZES_COUNT];
        room = new int[SIZES_COUNT];
        for (int i = 0; i < SIZES_COUNT; i++) {
            int sizeClass = SIZES[i];
            int slices = slicesPerChunk(sizeClass, pageKinds, config.sliceSize);
            int chunkSize = slices * config.sliceSize;
            int classSlots = slotsPerChunk(sizeClass, chunkSize);
            chunkSlices[i] = slices;
            slots[i] = classSlots;
            room[i] = chunkSize - classSlots * sizeClass;
        }
    }
}
