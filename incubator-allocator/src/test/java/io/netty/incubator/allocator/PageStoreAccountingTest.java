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
import io.netty.incubator.allocator.PageStoreAllocators.Memory;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.netty.incubator.allocator.BufferChecks.assertDisjoint;
import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.POOLED_BUFFER_SIZE;
import static io.netty.incubator.allocator.PageStoreAllocators.aboveASegment;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.pooled;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The allocator's used memory, as {@code usedDirectMemory()} and {@code usedHeapMemory()} report it: what the first
 * buffers of each kind take, and that memory given back is memory the next round uses, so that nothing leaks or is
 * counted twice. Expected amounts come from the configuration and the size class table. Where regions are
 * {@code malloc}'d, the first buffer takes a segment; where they are mapped, the slices it claims.
 */
class PageStoreAccountingTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    private AdaptiveByteBufAllocator allocator(Memory kind) {
        return newAllocator(closer, ticker, kind);
    }

    private static ByteBuf allocate(AdaptiveByteBufAllocator alloc, Memory kind, int size) {
        return kind.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size);
    }

    private static long used(AdaptiveByteBufAllocator alloc, Memory kind) {
        return kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
    }

    /** The bytes of the chunk of the size class of {@code size}. */
    private static long chunkBytes(Memory kind, int size) {
        PageStoreConfig config = kind.config();
        return (long) new SizeClassTable(config).chunkSlices[SizeClassTable.sizeClassIndex(size)] * config.sliceSize;
    }

    /**
     * Exactly what the first buffer of each kind takes: a segment, or the slices of its chunk where regions are mapped;
     * a span of 5 slices takes a segment or its slices, and a second one in that segment nothing more or its slices; a
     * buffer above a segment takes its own memory or whole segments; and a segment's worth exactly, plus one buffer,
     * takes a second segment.
     */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void usedMemoryIsWhatTheFirstBufferOfEachKindTakes(Memory kind) {
        PageStoreConfig config = kind.config();
        long segment = config.segmentSize;
        long slice = config.sliceSize;
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        try {
            AdaptiveByteBufAllocator alloc = allocator(kind);
            live.add(allocate(alloc, kind, 1024));
            assertEquals(kind.mapped ? chunkBytes(kind, 1024) : segment, used(alloc, kind),
                    "a size class's first buffer");
            releaseAll(live);

            // Spans of 5 slices, on an allocator of their own: the first takes a segment, or its slices where mapped,
            // and the second, in that segment, takes nothing more, or its slices. Low-memory mode has no spans unless
            // the regions are mapped, where the store serves what is above the largest size a heap pools: each is an
            // allocation of its own otherwise.
            AdaptiveByteBufAllocator spans = allocator(kind);
            int span = (int) (4 * slice + slice / 2);
            boolean own = !pooled(span) && !(kind.mapped && span > AdaptivePoolingAllocator.MAX_POOLED_BUF_SIZE);
            live.add(allocate(spans, kind, span));
            assertEquals(own ? span : kind.mapped ? 5 * slice : segment, used(spans, kind), "a span of 5 slices");
            live.add(allocate(spans, kind, span));
            assertEquals(own ? 2L * span : kind.mapped ? 10 * slice : segment, used(spans, kind),
                    "a second span of 5 slices");
            releaseAll(live);

            AdaptiveByteBufAllocator oneShot = allocator(kind);
            live.add(allocate(oneShot, kind, (int) segment + 1));
            assertEquals(kind.mapped ? 2 * segment : segment + 1, used(oneShot, kind),
                    "a buffer above a segment: a run of two segments where mapped, else its own memory");
            releaseAll(live);

            AdaptiveByteBufAllocator exact = allocator(kind);
            live.add(allocate(exact, kind, (int) segment));
            assertEquals(segment, used(exact, kind), "a whole segment");
            live.add(allocate(exact, kind, 1));
            assertEquals(segment + (kind.mapped ? chunkBytes(kind, 1) : segment), used(exact, kind),
                    "one more buffer takes a second segment, or the slices of its chunk");
        } finally {
            releaseAll(live);
        }
    }

    /** One thread-local heap or stripe, and who releases. */
    static final class Round {
        final Memory kind;
        final boolean threadLocal;
        final int size;
        final boolean remote;
        final int order;

        Round(Memory kind, boolean threadLocal, int size, boolean remote, int order) {
            this.kind = kind;
            this.threadLocal = threadLocal;
            this.size = size;
            this.remote = remote;
            this.order = order;
        }

        @Override
        public String toString() {
            return kind + ", " + (threadLocal ? "thread-local heap" : "stripe") + ", " + size + " bytes, released by "
                    + (remote ? "another thread" : "the owner") + ", " + new String[] {"in order", "reversed",
                    "every other one first"}[order];
        }
    }

    static Stream<Round> rounds() {
        List<Round> rounds = new ArrayList<Round>();
        for (Memory kind : Memory.values()) {
            for (boolean threadLocal : new boolean[] {true, false}) {
                for (int size : new int[] {256, 1024, 16_896}) {
                    for (boolean remote : new boolean[] {false, true}) {
                        for (int order = 0; order < 3; order++) {
                            rounds.add(new Round(kind, threadLocal, size, remote, order));
                        }
                    }
                }
            }
        }
        return rounds.stream();
    }

    private static List<ByteBuf> inReleaseOrder(List<ByteBuf> buffers, int order) {
        List<ByteBuf> ordered = new ArrayList<ByteBuf>(buffers);
        if (order == 1) {
            Collections.reverse(ordered);
        } else if (order == 2) {
            List<ByteBuf> everyOther = new ArrayList<ByteBuf>();
            List<ByteBuf> rest = new ArrayList<ByteBuf>();
            for (int i = 0; i < ordered.size(); i++) {
                (i % 2 == 0 ? everyOther : rest).add(ordered.get(i));
            }
            everyOther.addAll(rest);
            ordered = everyOther;
        }
        return ordered;
    }

    /**
     * A store with more whole segments held than one 64-bit word of a map covers keeps every one of them: they share no
     * memory and keep their bytes at both ends, the memory used is their segments, and once they are released the same
     * number can be held again without more memory.
     */
    @ParameterizedTest(name = "mapped: {0}")
    @ValueSource(booleans = {false, true})
    void aStoreOfManyWholeSegmentsKeepsEveryOne(boolean mapped) {
        if (mapped) {
            assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        }
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.TWO_MIB_SEGMENTS,
                mapped ? mmapWhereLinked() : null);
        int segment = Geometry.TWO_MIB_SEGMENTS.direct.segmentSize;
        // 66 segments in use, more than the 64 that one word of the store's maps covers.
        int count = 66;
        for (int round = 0; round < 2; round++) {
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            try {
                for (int i = 0; i < count; i++) {
                    ByteBuf buf = alloc.directBuffer(segment);
                    held.add(buf);
                    buf.setLong(0, 1000L * round + i + 1);
                    buf.setLong(segment - 8, -(1000L * round + i + 1));
                }
                assertDisjoint(held);
                assertEquals((long) count * segment, alloc.usedDirectMemory(), "round " + round);
                for (int i = 0; i < count; i++) {
                    assertEquals(1000L * round + i + 1, held.get(i).getLong(0));
                    assertEquals(-(1000L * round + i + 1), held.get(i).getLong(segment - 8));
                }
            } finally {
                releaseAll(held);
            }
        }
    }

    /**
     * A buffer of a whole region's segments holds no memory once released, with nothing allocated after it; the same
     * buffer again takes the memory again and keeps its bytes.
     */
    @ParameterizedTest(name = "mapped: {0}")
    @ValueSource(booleans = {false, true})
    void aBufferOfAWholeRegionHoldsNoMemoryOnceReleased(boolean mapped) {
        if (mapped) {
            assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        }
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.TWO_MIB_SEGMENTS,
                mapped ? mmapWhereLinked() : null);
        int size = Geometry.TWO_MIB_SEGMENTS.direct.regionSize;
        for (int round = 1; round <= 2; round++) {
            ByteBuf buf = alloc.directBuffer(size);
            try {
                assertEquals(size, alloc.usedDirectMemory(), "round " + round);
                buf.setLong(0, round).setLong(size - 8, -round);
                assertEquals(round, buf.getLong(0));
                assertEquals(-round, buf.getLong(size - 8));
            } finally {
                buf.release();
            }
            assertEquals(0, alloc.usedDirectMemory(), "round " + round + ": the released buffer kept its memory");
        }
    }

    /**
     * A released buffer of many segments gives back its own memory and no other: buffers of a whole segment allocated
     * before and after it keep their bytes, and the memory in use drops by its segments.
     */
    @Test
    void aReleasedBufferOfManySegmentsGivesBackOnlyItsOwnMemory() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.TWO_MIB_SEGMENTS, mmapWhereLinked());
        PageStoreConfig config = Geometry.TWO_MIB_SEGMENTS.direct;
        int segment = config.segmentSize;
        int size = (config.segmentsPerRegion() - 2) * segment;
        List<ByteBuf> neighbours = new ArrayList<ByteBuf>();
        try {
            neighbours.add(alloc.directBuffer(segment));
            ByteBuf large = alloc.directBuffer(size);
            neighbours.add(alloc.directBuffer(segment));
            for (int i = 0; i < neighbours.size(); i++) {
                stamp(neighbours.get(i), 5 + i, 0, 4096);
                neighbours.get(i).setLong(segment - 8, 5 + i);
            }
            long used = alloc.usedDirectMemory();
            large.release();
            for (int i = 0; i < neighbours.size(); i++) {
                verify(neighbours.get(i), 5 + i, 4096);
                assertEquals(5 + i, neighbours.get(i).getLong(segment - 8));
            }
            assertEquals(used - size, alloc.usedDirectMemory());
        } finally {
            releaseAll(neighbours);
        }
    }

    /**
     * Segments released before the store's maps grew are found after it: 33 segments of two full regions are released,
     * a buffer of a whole region's segments takes a third region, which makes the maps grow, and small buffers are then
     * served from the released segments, taking no memory.
     */
    @Test
    void releasedSegmentsAreFoundAfterTheMapsGrew() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.TWO_MIB_SEGMENTS, mmapWhereLinked());
        PageStoreConfig config = Geometry.TWO_MIB_SEGMENTS.direct;
        int segment = config.segmentSize;
        int regionSegments = config.segmentsPerRegion();
        List<ByteBuf> singles = new ArrayList<ByteBuf>();
        List<ByteBuf> others = new ArrayList<ByteBuf>();
        try {
            for (int i = 0; i < 2 * regionSegments; i++) {
                singles.add(alloc.directBuffer(segment));
            }
            List<ByteBuf> released = new ArrayList<ByteBuf>(singles.subList(0, 33));
            singles.subList(0, 33).clear();
            releaseAll(released);
            // Both regions have only the 33 released segments free: a whole region's worth needs a third.
            others.add(alloc.directBuffer(regionSegments * segment));
            long used = alloc.usedDirectMemory();
            // The third region is full: only the released segments can serve these.
            for (int i = 0; i < 4; i++) {
                others.add(alloc.directBuffer(1024));
            }
            assertEquals(used, alloc.usedDirectMemory(), "the released segments were not found again");
            List<ByteBuf> all = new ArrayList<ByteBuf>(singles);
            all.addAll(others);
            assertDisjoint(all);
        } finally {
            releaseAll(singles);
            releaseAll(others);
        }
    }

    /**
     * Buffers of one size fill three segments exactly, are all released, by the owner or by another thread and in
     * several orders, and the same round again needs no memory more: a slot, chunk or span that was lost would take a
     * segment of its own. The size of each scenario is checked first: the fill takes three segments' worth, and one
     * more buffer takes a segment, or its chunk's slices.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("rounds")
    void aSecondRoundAfterTheReleasesNeedsNoMoreMemory(Round round) throws Throwable {
        if (round.threadLocal) {
            assumeThreadLocalHeaps();
        }
        Memory kind = round.kind;
        final AdaptiveByteBufAllocator alloc = allocator(kind);
        PageStoreConfig config = kind.config();
        SizeClassTable table = new SizeClassTable(config);
        int index = SizeClassTable.sizeClassIndex(round.size);
        long perSegment = (long) table.slots[index] * (config.slicesPerSegment() / table.chunkSlices[index]);
        assertEquals(0, config.slicesPerSegment() % table.chunkSlices[index], "chunks tile a segment");
        final int count = (int) (3 * perSegment);
        final long newChunk = kind.mapped ? chunkBytes(kind, round.size) : config.segmentSize;
        // The scenario's size first, on an allocator of its own: the fill takes three segments' worth and one more
        // buffer takes a new chunk, so a round that does not fill its segments fails here and not silently below.
        final AdaptiveByteBufAllocator probe = allocator(kind);
        runOnThread(round.threadLocal, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int i = 0; i < count; i++) {
                live.add(allocate(probe, kind, round.size));
            }
            assertEquals(3L * config.segmentSize, used(probe, kind), "the fill is three segments");
            live.add(allocate(probe, kind, round.size));
            assertEquals(3L * config.segmentSize + newChunk, used(probe, kind), "one more buffer takes a new chunk");
            releaseAll(live);
        });
        final long[] firstRound = new long[1];
        runOnThread(round.threadLocal, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int pass = 0; pass < 2; pass++) {
                for (int i = 0; i < count; i++) {
                    live.add(allocate(alloc, kind, round.size));
                }
                if (pass == 0) {
                    firstRound[0] = used(alloc, kind);
                } else {
                    assertEquals(firstRound[0], used(alloc, kind), "the second round took memory");
                }
                final List<ByteBuf> ordered = inReleaseOrder(live, round.order);
                live.clear();
                if (round.remote) {
                    runOnThread(false, () -> releaseAll(ordered));
                } else {
                    releaseAll(ordered);
                }
            }
        });
        assertEquals(3L * config.segmentSize, firstRound[0]);
        assertEquals(firstRound[0], used(alloc, kind), "the releases do not change what is used");
    }

    /**
     * A heap that ended hands what it had to the next one: a second thread-local heap's identical round takes no
     * memory more than the first's.
     */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void aSecondHeapUsesWhatTheFirstOneFreed(Memory kind) throws Throwable {
        assumeThreadLocalHeaps();
        final AdaptiveByteBufAllocator alloc = allocator(kind);
        PageStoreConfig config = kind.config();
        // Two segments of 256-byte buffers, exactly: the probe on an allocator of its own shows that the fill takes two
        // segments and one buffer more takes a new chunk, so a round that did not fill its segments fails here.
        SizeClassTable table = new SizeClassTable(config);
        int index = SizeClassTable.sizeClassIndex(256);
        assertEquals(0, config.slicesPerSegment() % table.chunkSlices[index], "chunks tile a segment");
        final int count = 2 * table.slots[index] * (config.slicesPerSegment() / table.chunkSlices[index]);
        final AdaptiveByteBufAllocator probe = allocator(kind);
        runOnThread(true, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int i = 0; i < count; i++) {
                live.add(allocate(probe, kind, 256));
            }
            assertEquals(2L * config.segmentSize, used(probe, kind), "the fill is two segments");
            live.add(allocate(probe, kind, 256));
            assertEquals(2L * config.segmentSize + (kind.mapped ? chunkBytes(kind, 256) : config.segmentSize),
                    used(probe, kind), "one more buffer takes a new chunk");
            releaseAll(live);
        });
        final long[] first = new long[1];
        runOnThread(true, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int i = 0; i < count; i++) {
                live.add(allocate(alloc, kind, 256));
            }
            first[0] = used(alloc, kind);
            releaseAll(live);
        });
        assertEquals(2L * config.segmentSize, first[0], "the first heap's round");
        runOnThread(true, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int i = 0; i < count; i++) {
                live.add(allocate(alloc, kind, 256));
            }
            assertEquals(first[0], used(alloc, kind), "the second heap took memory");
            releaseAll(live);
        });
        assertEquals(first[0], used(alloc, kind));
    }

    /**
     * Free memory serves other sizes: spans of 4 slices, freed, serve longer spans from the same segment, and the
     * chunks of one size class, freed, serve another class's. The longer spans are of the second page kind's length: 8
     * slices in a direct segment, twice the first, and 7 in a heap segment, which are fewer than twice, since a span
     * longer than the second kind starts at a multiple of it and 8 slices would fit 4 times in 63, not 7.
     */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void freedMemoryServesOtherSizes(Memory kind) {
        PageStoreConfig config = kind.config();
        int slice = config.sliceSize;
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        try {
            // Low-memory mode has no spans. The longer spans are of the second page kind's length, which starts at a
            // multiple of it: 8 slices in a direct segment, 7 in a heap segment.
            int longer = new SizeClassTable(config).pageKinds[1] * slice - slice / 2;
            if (pooled(longer)) {
                AdaptiveByteBufAllocator alloc = allocator(kind);
                int count = config.slicesPerSegment() / 4;
                for (int i = 0; i < count; i++) {
                    live.add(allocate(alloc, kind, 3 * slice + slice / 2));
                }
                long filled = used(alloc, kind);
                assertEquals(kind.mapped ? 4L * count * slice : config.segmentSize, filled,
                        "the spans fill one segment");
                releaseAll(live);
                for (int i = 0; i < count / 2; i++) {
                    live.add(allocate(alloc, kind, longer));
                }
                assertEquals(filled, used(alloc, kind), "longer spans from the freed spans of 4");
                releaseAll(live);
            }

            // Chunks: the first class gives its chunks back but the bytes a heap keeps, which the second cannot have.
            SizeClassTable table = new SizeClassTable(config);
            int first = SizeClassTable.sizeClassIndex(1024);
            int second = SizeClassTable.sizeClassIndex(4096);
            assertEquals(1, table.chunkSlices[first], "one-slice chunks");
            assertEquals(1, table.chunkSlices[second], "one-slice chunks");
            AdaptiveByteBufAllocator chunks = allocator(kind);
            long slicesTaken = 3L * config.slicesPerSegment();
            for (long i = 0; i < slicesTaken * table.slots[first]; i++) {
                live.add(allocate(chunks, kind, 1024));
            }
            long both = used(chunks, kind);
            assertEquals(3L * config.segmentSize, both);
            releaseAll(live);
            // Had nothing been reused, the second class would need a segment of its own.
            long room = (slicesTaken - AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES / slice) / 2;
            for (long i = 0; i < room * table.slots[second]; i++) {
                live.add(allocate(chunks, kind, 4096));
            }
            assertEquals(both, used(chunks, kind), "the freed chunks of one class serve the other");
        } finally {
            releaseAll(live);
        }
    }

    /** With nothing live, the close gives back everything, and closing again is harmless. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void closeReturnsEverything(Memory kind) throws Throwable {
        AdaptiveByteBufAllocator alloc = allocator(kind);
        final List<ByteBuf> live = new ArrayList<ByteBuf>();
        for (int size : new int[] {100, 5000, 300_000, kind.config().segmentSize, kind.config().segmentSize + 1}) {
            live.add(allocate(alloc, kind, size));
        }
        runOnThread(false, () -> live.add(allocate(alloc, kind, 2000)));
        assertTrue(used(alloc, kind) > 0);
        releaseAll(live);
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertEquals(0, alloc.usedHeapMemory());
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertEquals(0, alloc.usedHeapMemory());
    }

    /**
     * A buffer that outgrows its slot leaves the slot free: as many grow-and-release cycles as would fill several
     * segments if each kept its slot keep the memory at one segment (or the slices of its chunks where mapped).
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aBufferThatOutgrowsItsSlotGivesItBack(boolean direct) {
        Memory kind = direct ? Memory.DIRECT_MALLOC : Memory.HEAP;
        AdaptiveByteBufAllocator alloc = allocator(kind);
        long segment = kind.config().segmentSize;
        int cycles = (int) (4 * segment / 1024);
        long perCycle = -1;
        for (int i = 0; i < cycles; i++) {
            ByteBuf buf = allocate(alloc, kind, 1000);
            buf.capacity(1500);
            buf.release();
            if (i == 0) {
                perCycle = used(alloc, kind);
                assertEquals(segment, perCycle);
            }
            assertEquals(perCycle, used(alloc, kind));
        }
    }

    /**
     * A stripe that no thread allocates on keeps its chunks: purge passes and allocations above a segment leave them,
     * and its next buffer of the class takes no memory.
     */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aStripeNobodyAllocatesOnKeepsItsChunks(Memory kind) throws Exception {
        AdaptiveByteBufAllocator alloc = allocator(kind);
        int segment = kind.config().segmentSize;
        int count = (int) (2L * segment / 1024);
        runOnThread(false, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int i = 0; i < count; i++) {
                live.add(allocate(alloc, kind, 1024));
            }
            releaseAll(live);
        });
        useUntilQuiet(alloc, ticker, aboveASegment(alloc, kind.direct, segment));
        long kept = used(alloc, kind);
        assertTrue(kept > 0, "the stripe gave its chunks up");
        useUntilQuiet(alloc, ticker, aboveASegment(alloc, kind.direct, segment));
        assertEquals(kept, used(alloc, kind), "a second quiet time gave memory back");
        runOnThread(false, () -> {
            ByteBuf buf = allocate(alloc, kind, 1024);
            assertEquals(kept, used(alloc, kind), "the next buffer of the class took memory");
            buf.release();
        });
    }

    /**
     * Allocations of one size class give the chunk of another, idle one back: a heap gives up the empty chunk a size
     * class keeps once the class has been idle for the decay, on a thread with a heap of its own and on one without,
     * whatever else shares its segment. Seen through the segment: the larger class (100,000 bytes, 16896 in low-memory
     * mode) fills one segment but for one slot, the idle class (1 KiB) keeps one chunk in a segment of its own, and
     * once the clock moved and the larger class allocated again, that segment is gone and one segment is used.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT_MALLOC,true", "DIRECT_MALLOC,false", "HEAP,true", "HEAP,false"})
    void allocationsOfOneSizeClassGiveAnotherIdleOnesChunksBack(Memory kind, boolean threadLocal) throws Exception {
        if (threadLocal) {
            assumeThreadLocalHeaps();
        }
        PageStoreConfig config = kind.config();
        SizeClassTable table = new SizeClassTable(config);
        int larger = SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE);
        // Every slice of the segment is in a chunk of the larger class, and one slot of the last chunk is free.
        int count = config.slicesPerSegment() / table.chunkSlices[larger] * table.slots[larger] - 1;
        AdaptiveByteBufAllocator alloc = allocator(kind);
        runOnThread(threadLocal, () -> {
            List<ByteBuf> kept = new ArrayList<ByteBuf>();
            try {
                for (int i = 0; i < count; i++) {
                    kept.add(allocate(alloc, kind, POOLED_BUFFER_SIZE));
                }
                assertEquals(config.segmentSize, used(alloc, kind), "the larger class fills one segment");
                allocate(alloc, kind, 1024).release();
                assertEquals(2L * config.segmentSize, used(alloc, kind),
                        "the idle class's chunk has a segment of its own");
                // The free slot serves the larger class: no span is claimed, so nothing lands in the second segment. A
                // step is enough allocations for the heap to check its decay, which counts them.
                Runnable use = pooledBuffers(alloc, kind.direct);
                for (int steps = 0; used(alloc, kind) != config.segmentSize; steps++) {
                    if (steps == 1000) {
                        fail("the idle size class's chunk was not given back in 1000 steps");
                    }
                    ticker.advance(2, TimeUnit.HOURS);
                    use.run();
                }
            } finally {
                releaseAll(kept);
            }
        });
    }

    /**
     * Whatever was released serves the same buffers again: 1 KiB buffers fill two segments and a chunk of a third, are
     * all released, and the same buffers, then buffers of the larger page kind for a quarter of the bytes, take no
     * memory more. With mapped regions the free slices that still have memory behind them are taken before the
     * never-used ones of the third segment, which would be committed.
     */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void aRoundAfterEverythingWasReleasedTakesNoMemory(Memory kind) {
        PageStoreConfig config = kind.config();
        int slots = new SizeClassTable(config).slots[SizeClassTable.sizeClassIndex(1024)];
        int count = 2 * config.slicesPerSegment() * slots + 1;
        AdaptiveByteBufAllocator alloc = allocator(kind);
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        try {
            PageStoreAllocators.fillKeptEmptyBytes(alloc, kind);
            for (int i = 0; i < count; i++) {
                live.add(allocate(alloc, kind, 1024));
            }
            long used = used(alloc, kind);
            releaseAll(live);
            for (int i = 0; i < count; i++) {
                live.add(allocate(alloc, kind, 1024));
            }
            assertEquals(used, used(alloc, kind), "the same buffers again");
            releaseAll(live);
            long kept = AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES;
            for (long taken = 0; taken < (used - kept) / 4; taken += POOLED_BUFFER_SIZE) {
                live.add(allocate(alloc, kind, POOLED_BUFFER_SIZE));
            }
            assertEquals(used, used(alloc, kind), "buffers of the larger kind");
        } finally {
            releaseAll(live);
        }
    }

    /**
     * Mapped regions: spans longer than the second page kind (12 slices) take the free slices that still have memory
     * behind them, in a segment higher up, before the lowest segment's never-used ones, which they would commit. Four
     * segments hold four spans each, two of which are kept, so that no group of the third kind is free in them; the
     * free slices of the two lower segments are purged, those of the two upper ones are released after, so they keep
     * their memory. The spans that fit the upper segments' free groups of the second kind then take no memory more.
     */
    @Test
    void spansLongerThanTheSecondKindTakeFreeSlicesThatHaveMemoryFirst() {
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        int span = 11 * config.sliceSize + config.sliceSize / 2;
        // 12 slices start at multiples of 8: 4 per segment of 64 slices.
        int perSegment = 4;
        int lower = 2;
        int upper = 2;
        AdaptiveByteBufAllocator alloc = allocator(Memory.DIRECT_MAPPED);
        List<ByteBuf> first = new ArrayList<ByteBuf>();
        List<ByteBuf> second = new ArrayList<ByteBuf>();
        List<ByteBuf> again = new ArrayList<ByteBuf>();
        List<ByteBuf> kept = new ArrayList<ByteBuf>();
        try {
            // The first and the third span of each segment stay: no group of the third kind is whole in it, and the
            // 8-groups at 16 and at 48 are free.
            for (int i = 0; i < perSegment * (lower + upper); i++) {
                ByteBuf buf = alloc.directBuffer(span);
                if (i % 2 == 0) {
                    kept.add(buf);
                } else {
                    (i < perSegment * lower ? first : second).add(buf);
                }
            }
            releaseAll(first);
            useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true));
            releaseAll(second);
            long used = alloc.usedDirectMemory();
            for (int i = 0; i < perSegment / 2 * upper; i++) {
                again.add(alloc.directBuffer(span));
            }
            assertEquals(used, alloc.usedDirectMemory(), "spans of 12 slices took memory of their own");
        } finally {
            releaseAll(again);
            releaseAll(first);
            releaseAll(second);
            releaseAll(kept);
        }
    }

    /**
     * Mapped regions: a wholly free group of the third kind with one group of the second kind committed in it, and the
     * rest never used or purged, serves a span of the second kind from the committed group, not from the lowest
     * start, which would commit. The committed free slices are looked up as the groups they form themselves: here an
     * 8-group, though the 32-group that holds it is free whole.
     */
    @Test
    void aWhollyFreeGroupWithOnlyOneSmallerGroupCommittedServesFromTheCommittedGroup() {
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        SizeClassTable table = new SizeClassTable(config);
        assumeTrue(java.util.Arrays.equals(new int[] {1, 8, 32}, table.pageKinds)
                && table.chunkSlices[SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE)] == 8,
                "the groups of this test are of 1, 8 and 32 slices");
        int span = 7 * config.sliceSize + config.sliceSize / 2;
        AdaptiveByteBufAllocator alloc = allocator(Memory.DIRECT_MAPPED);
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        List<ByteBuf> group = new ArrayList<ByteBuf>();
        try {
            // The chunk of the larger class, kept by the heap, takes the first 8 slices of the first segment.
            pooledBuffers(alloc, true).run();
            // Spans of 8 slices: three more fill the first 32-group, four fill the second one.
            for (int i = 0; i < 3; i++) {
                held.add(alloc.directBuffer(span));
            }
            for (int i = 0; i < 4; i++) {
                group.add(alloc.directBuffer(span));
            }
            // Three of the four are freed and purged; the third, kept until after, stays committed.
            for (int i : new int[] {0, 1, 3}) {
                group.get(i).release();
                group.set(i, null);
            }
            useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true));
            group.get(2).release();
            group.set(2, null);
            long used = alloc.usedDirectMemory();
            held.add(alloc.directBuffer(span));
            assertEquals(used, alloc.usedDirectMemory(), "a span of 8 slices committed memory of its own");
        } finally {
            releaseRemaining(held);
            releaseRemaining(group);
        }
    }

    /** Mapped regions: a span as long as the second of two spans of a free group the purge left takes its slices. */
    @Test
    void aGroupPurgedInPartServesItsOtherSlices() {
        Memory kind = Memory.DIRECT_MAPPED;
        AdaptiveByteBufAllocator alloc = allocator(kind);
        PageStoreConfig config = kind.config();
        int slice = config.sliceSize;
        PageStoreAllocators.assumePooled(3 * slice);
        ByteBuf first = null;
        ByteBuf rest = null;
        ByteBuf probe = null;
        ByteBuf next = null;
        ByteBuf segment = null;
        ByteBuf served = null;
        try {
            first = alloc.directBuffer(3 * slice);
            rest = alloc.directBuffer(5 * slice);
            probe = alloc.directBuffer(3 * slice);
            next = alloc.directBuffer(8 * slice);
            long start = first.memoryAddress();
            long restAddress = rest.memoryAddress();
            assertEquals(start + 3L * slice, restAddress, "the two spans are the first 8 slices");
            assertEquals(start + 8L * slice, probe.memoryAddress(), "the spans follow each other");
            assertEquals(start + 16L * slice, next.memoryAddress(), "a span of 8 slices starts at a multiple of 8");
            long used = alloc.usedDirectMemory();
            // The first span waits the purge delay; the second is freed after it.
            first.release();
            first = null;
            ticker.advance(2, TimeUnit.HOURS);
            rest.release();
            rest = null;
            // A whole segment runs the purge pass and takes an empty segment.
            segment = alloc.directBuffer(config.segmentSize);
            used += config.segmentSize - 3L * slice;
            assertEquals(used, alloc.usedDirectMemory(), "the purge took the first span, and no more");
            served = alloc.directBuffer(5 * slice);
            assertEquals(used, alloc.usedDirectMemory(),
                    "a span committed memory while free slices that fit it had memory");
            assertEquals(restAddress, served.memoryAddress(), "the span took the slices the purge left");
        } finally {
            // A released buffer's object is pooled: it is not asked for its count.
            for (ByteBuf buf : new ByteBuf[] {first, rest, probe, next, segment, served}) {
                if (buf != null) {
                    buf.release();
                }
            }
        }
    }

    /** Segments the tests of what a partly used segment serves fill. */
    private static final int SEGMENTS = 8;

    /** The bytes one buffer of {@code size} keeps taken: its chunk's span, or its own span above the size classes. */
    private static long heldBytes(Memory kind, int size) {
        long slice = kind.config().sliceSize;
        return SizeClassTable.sizeClassIndex(size) == SizeClassTable.SIZES_COUNT
                ? (size + slice - 1) / slice * slice : chunkBytes(kind, size);
    }

    /** Releases the buffers of {@code list} from index {@code from} to {@code to}, and forgets them. */
    private static void releaseRange(List<ByteBuf> list, int from, int to) {
        for (int i = from; i < to; i++) {
            list.get(i).release();
            list.set(i, null);
        }
    }

    private static void releaseRemaining(List<ByteBuf> list) {
        for (ByteBuf buf : list) {
            if (buf != null) {
                buf.release();
            }
        }
        list.clear();
    }

    /** The span, in slices, of a chunk of the size class of {@code size}. */
    private static int chunkSlices(Memory kind, int size) {
        return new SizeClassTable(kind.config()).chunkSlices[SizeClassTable.sizeClassIndex(size)];
    }

    /**
     * Fills {@link #SEGMENTS} segments with buffers of {@code firstSize} and releases all but one in each segment,
     * which pins its span: the segment is nearly free. Then allocates buffers of {@code secondSizes}, a quarter of what
     * was released in all. Used memory must not rise: the free slices of the segments serve the second sizes, whatever
     * the first one was. A quarter and not more: a kept span breaks one aligned group of the longest kind in its
     * segment, a third of a 63-slice heap segment, and what a size class keeps queued breaks a few more, so half of
     * what was released asks for more 21-slice chunks than the heap segments have whole groups for.
     */
    private void assertAPartlyUsedSegmentServes(Memory kind, int firstSize, int... secondSizes) {
        AdaptiveByteBufAllocator alloc = allocator(kind);
        List<ByteBuf> kept = new ArrayList<ByteBuf>();
        List<ByteBuf> rest = new ArrayList<ByteBuf>();
        List<ByteBuf> served = new ArrayList<ByteBuf>();
        try {
            PageStoreAllocators.allocateKeepingOnePerSegment(alloc, kind, firstSize, SEGMENTS, kept, rest);
            long filled = used(alloc, kind);
            assertEquals(SEGMENTS * (long) kind.config().segmentSize, filled, "one segment per kept buffer");
            releaseAll(rest);
            long released = filled - SEGMENTS * heldBytes(kind, firstSize);
            for (int size : secondSizes) {
                // A quarter of what was released, shared by the sizes.
                long bytes = released / 4 / secondSizes.length;
                for (long taken = 0; taken < bytes; taken += size) {
                    served.add(allocate(alloc, kind, size));
                    assertEquals(filled, used(alloc, kind), "a buffer of " + size + " bytes after " + taken
                            + " of " + bytes + " bytes of them, with the segments nearly free");
                }
            }
        } finally {
            releaseAll(served);
            releaseAll(kept);
            releaseAll(rest);
        }
    }

    /**
     * A segment kept by one buffer serves the other page kinds: after 1 KiB buffers filled segments and all but one in
     * each segment were released, buffers of a larger page kind take the free slices of those segments, and used memory
     * does not rise. The kind of a chunk is the length of its span, in slices; one that is the whole segment (a heap
     * segment of 31 slices) needs an empty segment.
     */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aSegmentKeptByOneBufferServesTheOtherPageKinds(Memory kind) {
        assumeTrue(chunkSlices(kind, POOLED_BUFFER_SIZE) < kind.config().slicesPerSegment(),
                "the larger kind is a whole segment");
        assertAPartlyUsedSegmentServes(kind, 1024, POOLED_BUFFER_SIZE);
    }

    /** As above, the kinds swapped: a segment kept by a buffer of the larger kind serves 1 KiB buffers. */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aSegmentKeptByABufferOfTheLargerKindServesTheSmallerKind(Memory kind) {
        assumeTrue(chunkSlices(kind, POOLED_BUFFER_SIZE) < kind.config().slicesPerSegment(),
                "the larger kind is a whole segment");
        assertAPartlyUsedSegmentServes(kind, POOLED_BUFFER_SIZE, 1024);
    }

    /** Buffers above the size classes, spans of 4 and 12 slices, take the free slices of a segment kept by a chunk. */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aSegmentKeptByOneBufferServesBuffersAboveTheSizeClasses(Memory kind) {
        int slice = kind.config().sliceSize;
        int shorter = 3 * slice + slice / 2;
        int longer = 11 * slice + slice / 2;
        PageStoreAllocators.assumePooled(longer);
        assertAPartlyUsedSegmentServes(kind, 1024, shorter, longer);
    }

    /** As above, reversed: a segment kept by a buffer above the size classes serves 1 KiB buffers. */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void buffersAboveTheSizeClassesLeaveRoomForChunksBesideThem(Memory kind) {
        int slice = kind.config().sliceSize;
        int longer = 11 * slice + slice / 2;
        PageStoreAllocators.assumePooled(longer);
        assertAPartlyUsedSegmentServes(kind, longer, 1024);
    }

    /**
     * A span takes the smallest free group that fits before a larger one is cut. Segments hold chunks of 1 KiB buffers
     * and chunks of the larger page kind; the first chunk of the larger kind and a few one-slice chunks further up are
     * released: a whole group of the larger kind is free below the single free slices. One-slice chunks take the
     * single slices and leave the group, so that a chunk of the larger kind still finds it: used memory does not
     * rise. A one-slice chunk that took the lowest free slice would cut the group and the larger chunk would need a
     * segment of its own.
     */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aSpanTakesTheSmallestFreeGroupBeforeALargerOneIsCut(Memory kind) {
        PageStoreConfig config = kind.config();
        SizeClassTable table = new SizeClassTable(config);
        int small = SizeClassTable.sizeClassIndex(1024);
        int large = SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE);
        int perSegment = config.slicesPerSegment();
        assumeTrue(table.chunkSlices[small] == 1 && table.chunkSlices[large] > 1
                && table.chunkSlices[large] < perSegment,
                "the kinds of this execution are not 1 and a group of a segment");
        int smallSlots = table.slots[small];
        int largeSlots = table.slots[large];
        int largeChunks = 6;
        int singles = 6;
        int spacing = 9;
        int smallChunks = 3 * perSegment + 8;
        AdaptiveByteBufAllocator alloc = allocator(kind);
        List<ByteBuf> larger = new ArrayList<ByteBuf>();
        List<ByteBuf> smaller = new ArrayList<ByteBuf>();
        List<ByteBuf> served = new ArrayList<ByteBuf>();
        try {
            PageStoreAllocators.fillKeptEmptyBytes(alloc, kind);
            for (int i = 0; i < largeChunks * largeSlots; i++) {
                larger.add(allocate(alloc, kind, POOLED_BUFFER_SIZE));
            }
            for (int i = 0; i < smallChunks * smallSlots; i++) {
                smaller.add(allocate(alloc, kind, 1024));
            }
            long filled = used(alloc, kind);
            long slices = AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES / config.sliceSize
                    + (long) largeChunks * table.chunkSlices[large] + smallChunks;
            assertEquals((slices + perSegment - 1) / perSegment * config.segmentSize, filled,
                    "chunks of both kinds fill the same segments");
            // The group: the first chunk of the larger kind.
            releaseRange(larger, 0, largeSlots);
            // The single slices: one-slice chunks, further up than the lowest segment and not next to each other.
            for (int i = 0; i < singles; i++) {
                int chunk = perSegment + spacing * i;
                releaseRange(smaller, chunk * smallSlots, (chunk + 1) * smallSlots);
            }
            assertEquals(filled, used(alloc, kind), "nothing is given back with the purge delay not passed");
            for (int i = 0; i < singles / 2 * smallSlots; i++) {
                served.add(allocate(alloc, kind, 1024));
            }
            assertEquals(filled, used(alloc, kind), "one-slice chunks in the single free slices");
            for (int i = 0; i < largeSlots; i++) {
                served.add(allocate(alloc, kind, POOLED_BUFFER_SIZE));
            }
            assertEquals(filled, used(alloc, kind), "a chunk of the larger kind in the group left whole");
        } finally {
            releaseAll(served);
            releaseRemaining(smaller);
            releaseRemaining(larger);
        }
    }
}
