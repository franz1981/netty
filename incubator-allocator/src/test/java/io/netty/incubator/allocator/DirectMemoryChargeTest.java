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
import jdk.jfr.consumer.RecordedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.POOLED_BUFFER_SIZE;
import static io.netty.incubator.allocator.PageStoreAllocators.chunksKept;
import static io.netty.incubator.allocator.PageStoreAllocators.keepEmptyChunks;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static io.netty.incubator.allocator.PageStoreAllocators.pooled;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.wholeSegments;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The allocator's direct memory against Netty's direct memory counter, the one {@code -XX:MaxDirectMemorySize}
 * limits: charged by what the allocator uses, credited by its close, and an allocation past the limit throws and
 * leaves the allocator usable. The counter is the JVM's: it also moves whenever the finalizer frees another test's
 * allocator, which only credits it, so it is checked one way: charged by no more than the allocator reports, and
 * back to its base or below once the allocator is closed.
 */
@Isolated("Fills PlatformDependent's direct memory counter past its limit, which concurrent allocations would hit")
final class DirectMemoryChargeTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @BeforeEach
    void counted() {
        assumeTrue(PlatformDependent.usedDirectMemory() >= 0, "the direct memory counter is off");
    }

    private AdaptiveByteBufAllocator allocator(boolean mapped) {
        if (mapped) {
            assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
            return newAllocator(closer, ticker, Geometry.DEFAULTS, mmapWhereLinked());
        }
        return newAllocator(closer, ticker, Geometry.DEFAULTS, null);
    }

    /** The counter rose by {@code bytes} at most since {@code base}. */
    private static void assertChargedAtMost(long base, long bytes, String message) {
        long charged = PlatformDependent.usedDirectMemory() - base;
        assertTrue(charged <= bytes, message + ": charged " + charged + ", the allocator reports " + bytes);
    }

    /** The counter is back to {@code base} or below. */
    private static void assertCredited(long base) {
        long used = PlatformDependent.usedDirectMemory();
        assertTrue(used <= base, "not credited: " + (used - base) + " bytes above the base");
    }

    /**
     * The counter is never charged above what the allocator reports as used, whether the regions are {@code malloc}'d
     * (charged by their allocation) or mapped (by the slices claimed), also when released memory serves the same
     * buffers again, and the close does not leave it charged. Both bounds are one-sided on purpose: a finalizer of an
     * allocator another test leaked may credit the JVM-wide counter at any time, so the counter may be below what is
     * used, and an exact bound could fail on correct code. A double credit is not covered by any test.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void directMemoryIsNeverChargedAboveWhatIsUsedNorLeftChargedByTheClose(boolean mapped) {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        ByteBuf small = alloc.directBuffer(1024);
        ByteBuf medium = alloc.directBuffer(100_000);
        long used = alloc.usedDirectMemory();
        assertTrue(used > 0);
        assertChargedAtMost(base, used, "two buffers");
        small.release();
        medium.release();
        ByteBuf again = alloc.directBuffer(1024);
        ByteBuf againMedium = alloc.directBuffer(100_000);
        assertEquals(used, alloc.usedDirectMemory(), "released memory serves the same buffers");
        assertChargedAtMost(base, used, "the same two buffers again");
        again.release();
        againMedium.release();
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertCredited(base);
    }

    /**
     * With the counter full, an allocation that needs memory throws {@link OutOfDirectMemoryError} from
     * {@code directBuffer()} and changes nothing; released memory still serves; once the limit has room again, the
     * allocator allocates, and the bytes of the buffers it kept are intact.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAllocationPastTheLimitThrowsAndTheAllocatorRecovers(boolean mapped) {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        // The released buffer that serves again: a segment, or in low-memory mode, where a segment is a buffer of its
        // own, the largest size class.
        int served = pooled(segment) ? segment : AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS;
        ByteBuf kept = alloc.directBuffer(1024);
        stamp(kept, 1);
        ByteBuf servedBuffer = alloc.directBuffer(served);
        servedBuffer.release();
        long used = alloc.usedDirectMemory();
        long filler = overfill();
        try {
            ByteBuf reused;
            try {
                reused = alloc.directBuffer(served);
            } catch (OutOfDirectMemoryError e) {
                // An OutOfMemoryError would end the whole JUnit run, not this test.
                throw new AssertionError("released memory did not serve: it needed a charge", e);
            }
            assertEquals(used, alloc.usedDirectMemory(), "released memory serves, and charges nothing");
            assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(segment));
            assertEquals(used, alloc.usedDirectMemory(), "the failed allocation took nothing");
            reused.release();
        } finally {
            credit(filler);
        }
        ByteBuf more = alloc.directBuffer(segment);
        ByteBuf moreAgain = alloc.directBuffer(segment);
        stamp(more, 2);
        verify(more, 2);
        verify(kept, 1);
        assertChargedAtMost(base, alloc.usedDirectMemory(), "after the recovery");
        more.release();
        moreAgain.release();
        kept.release();
        alloc.close();
        assertCredited(base);
    }

    /**
     * Memory the allocator purged is credited to the counter, so the counter is never above what the allocator reports
     * once it has purged; and with the limit full, taking purged memory again needs a charge it cannot get, so it
     * throws {@link OutOfDirectMemoryError}, after the refused charge made the allocator give back the empty chunks
     * its stripe kept (nothing is in use, so it holds nothing then), and succeeds once the limit has room again.
     */
    @Test
    void purgedMemoryIsCreditedAndChargedAgain() {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(true);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        List<ByteBuf> segments = wholeSegments(alloc, segment, 4);
        long used = alloc.usedDirectMemory();
        assertChargedAtMost(base, used, "four segments");
        releaseAll(segments);
        useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true));
        long afterIdle = alloc.usedDirectMemory();
        assertTrue(afterIdle < used, "the allocator purged nothing");
        assertTrue(afterIdle > 0, "the stripe keeps empty chunks after the purge");
        assertChargedAtMost(base, afterIdle, "after the purge");
        long filler = overfill();
        try {
            assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(segment));
            assertEquals(0, alloc.usedDirectMemory(),
                    "the refused charge gave back the empty chunks the stripe kept, and took nothing");
        } finally {
            credit(filler);
        }
        ByteBuf again = alloc.directBuffer(segment);
        again.release();
        alloc.close();
        assertCredited(base);
    }

    /**
     * A run of segments whose second segment cannot be charged leaves the first one usable, and a segment whose charge
     * fails goes back to the store: with the limit one byte short of room, a buffer of three segments throws, and once
     * the limit has room all the other segments of the region are still free, so the whole test maps one region. The
     * first segment of the run had memory behind it, and the store purges it when the charge of the second fails
     * ({@link #aChargeTheLimitRefusesPurgesWhatIsFreeAndIsTriedAgain}); the run is tried again, the first segment is
     * charged again, and the second one fails again; the first segment goes back with its memory and serves a buffer of
     * one segment without a charge.
     */
    @Test
    void aSegmentRunThatCannotBeChargedGivesEverySegmentBack(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        long base = PlatformDependent.usedDirectMemory();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = allocator(true);
            PageStoreConfig config = Geometry.DEFAULTS.direct;
            int segment = config.segmentSize;
            ByteBuf kept = alloc.directBuffer(1024);
            stamp(kept, 1);
            // The segment of the released buffer has memory behind it: the first segment of the run needs no charge.
            alloc.directBuffer(segment).release();
            long used = alloc.usedDirectMemory();
            long filler = fillLeaving(1);
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            try {
                assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(3 * segment));
                assertEquals(used, alloc.usedDirectMemory(), "the first segment of the run went back with its memory");
                ByteBuf served = allocateOrFail(alloc, segment);
                assertEquals(used, alloc.usedDirectMemory(),
                        "the given-back segment served a segment without a charge");
                served.release();
            } finally {
                credit(filler);
            }
            try {
                held.addAll(wholeSegments(alloc, segment, config.segmentsPerRegion() - 1));
                verify(kept, 1);
                jfr.stop();
                assertEquals(1, jfr.events(PageStoreMapEvent.NAME).size(), "the regions mapped");
            } finally {
                releaseAll(held);
                kept.release();
            }
            alloc.close();
            assertCredited(base);
        }
    }

    /**
     * A span whose charge fails goes back to the store: with the limit full, 1 KiB buffers are served from the memory
     * the allocator has until one needs more and throws; a buffer released then serves the next one, the allocator
     * goes on serving once the limit has room, and every buffer kept its bytes. Both kinds of region. With mapped
     * regions, once every buffer is released the segments of the region serve whole-segment buffers, and the segment of
     * the 1 KiB chunks all the 1 KiB buffers it has room for: the whole test maps one region, which it does not if the
     * refused span was lost.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSizeClassThatCannotBeChargedFailsAndGoesOnServing(boolean mapped, @TempDir Path dir) throws Exception {
        // Only the mapped case reads events.
        assumeTrue(!mapped || PlatformDependent.isJfrEnabled(), "JFR is not available");
        long base = PlatformDependent.usedDirectMemory();
        try (JfrEvents jfr = mapped ? new JfrEvents(dir, false) : null) {
            AdaptiveByteBufAllocator alloc = allocator(mapped);
            PageStoreConfig config = Geometry.DEFAULTS.direct;
            SizeClassTable table = new SizeClassTable(config);
            int index = SizeClassTable.sizeClassIndex(1024);
            int cap = table.slots[index] * config.slicesPerSegment() + 1;
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            try {
                // The first buffer's region exists.
                held.add(alloc.directBuffer(1024));
                stamp(held.get(0), 1);
                long filler = overfill();
                try {
                    boolean thrown = false;
                    for (int i = 0; i < cap && !thrown; i++) {
                        try {
                            ByteBuf buf = alloc.directBuffer(1024);
                            held.add(buf);
                            stamp(buf, held.size());
                        } catch (OutOfDirectMemoryError e) {
                            thrown = true;
                        }
                    }
                    assertTrue(thrown, "no allocation was refused in " + cap + " buffers");
                    ByteBuf last = held.remove(held.size() - 1);
                    verify(last, held.size() + 1);
                    last.release();
                    ByteBuf replaced = alloc.directBuffer(1024);
                    held.add(replaced);
                    stamp(replaced, held.size());
                } finally {
                    credit(filler);
                }
                ByteBuf more = alloc.directBuffer(1024);
                held.add(more);
                stamp(more, held.size());
                for (int i = 0; i < held.size(); i++) {
                    verify(held.get(i), i + 1);
                }
                if (mapped) {
                    releaseAll(held);
                    held.addAll(wholeSegments(alloc, config.segmentSize, config.segmentsPerRegion() - 1));
                    int inSegment = config.slicesPerSegment() / table.chunkSlices[index] * table.slots[index];
                    for (int i = 0; i < inSegment; i++) {
                        held.add(alloc.directBuffer(1024));
                    }
                    jfr.stop();
                    assertEquals(1, jfr.events(PageStoreMapEvent.NAME).size(), "the regions mapped");
                }
            } finally {
                releaseAll(held);
            }
            alloc.close();
            assertEquals(0, alloc.usedDirectMemory());
            assertCredited(base);
        }
    }

    /**
     * A buffer whose growth to a span on another thread's heap cannot be charged stays as it was: its bytes are
     * intact, and releasing it on that thread, which is not its heap's owner, gives its slot back to its own heap.
     * What fails without the fix is the assertion in {@code SizeClassedChunk.release}, so it needs the assertions
     * the build enables ({@code -ea:io.netty...}).
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aGrowthThatCannotBeChargedLeavesTheBufferAsItWas(boolean mapped) throws Exception {
        assumeThreadLocalHeaps();
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        ByteBuf[] buf = new ByteBuf[1];
        runOnThread(true, () -> {
            buf[0] = alloc.directBuffer(1024);
            stamp(buf[0], 1);
        });
        runOnThread(true, () -> {
            long filler = overfill();
            try {
                assertThrows(OutOfDirectMemoryError.class, () -> buf[0].capacity(segment));
            } finally {
                credit(filler);
            }
            verify(buf[0], 1);
            buf[0].release();
        });
        alloc.close();
        assertCredited(base);
    }

    /**
     * The store holds free memory that a chunk of the larger page kind cannot use: committed one-slice free slices,
     * none beside another (every other chunk of 1 KiB buffers is kept), so no group of that kind is whole. A charge
     * the limit then refuses, one byte short, for the memory of a chunk of the larger kind purges that memory at once,
     * with the clock where it was (the purge delay is an hour), and is tried again: the buffer is served and a purge
     * was recorded. Without that, the allocation throws.
     */
    @Test
    void aChargeTheLimitRefusesPurgesWhatIsFreeAndIsTriedAgain(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        long base = PlatformDependent.usedDirectMemory();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = allocator(true);
            List<ByteBuf> kept = scatterFreeSlices(alloc);
            long used = alloc.usedDirectMemory();
            long filler = fillLeaving(1);
            try {
                ByteBuf served = allocateOrFail(alloc, POOLED_BUFFER_SIZE);
                stamp(served, 1);
                verify(served, 1);
                served.release();
            } finally {
                credit(filler);
            }
            releaseAll(kept);
            assertTrue(alloc.usedDirectMemory() < used, "the store purged nothing");
            jfr.stop();
            assertTrue(jfr.events(PageStorePurgeEvent.NAME).size() > 0, "no purge was recorded");
            List<RecordedEvent> reclaims = jfr.events(PageStoreReclaimEvent.NAME);
            assertEquals(1, reclaims.size(), "one reclaim was recorded");
            assertTrue(reclaims.get(0).getLong("length") > 0, "the reclaim gave nothing back");
            assertFalse(reclaims.get(0).getBoolean("alongside"), "no other thread was the purger");
            alloc.close();
            assertCredited(base);
        }
    }

    /**
     * The free slices of a segment that one buffer keeps serve a larger page kind at the limit: with the counter full
     * to the last byte, buffers of that kind are all served from the slices the allocator holds, nothing is charged,
     * and no region is mapped or given back. A segment that served one length only would refuse them, and the limit
     * would throw with most of the memory free.
     */
    @Test
    void theFreeSlicesOfAPartlyUsedSegmentServeAnotherKindAtTheLimit(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        assumeTrue(new SizeClassTable(Geometry.DEFAULTS.direct).chunkSlices[
                SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE)] < Geometry.DEFAULTS.direct.slicesPerSegment(),
                "the larger kind is a whole segment");
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(false);
        List<ByteBuf> kept = new ArrayList<ByteBuf>();
        List<ByteBuf> rest = new ArrayList<ByteBuf>();
        List<ByteBuf> served = new ArrayList<ByteBuf>();
        PageStoreAllocators.fillKeptEmptyBytes(alloc, PageStoreAllocators.Memory.DIRECT_MALLOC);
        PageStoreAllocators.allocateKeepingOnePerSegment(alloc, PageStoreAllocators.Memory.DIRECT_MALLOC, 1024, 8,
                kept, rest);
        long used = alloc.usedDirectMemory();
        releaseAll(rest);
        long released = used - 8L * Geometry.DEFAULTS.direct.sliceSize
                - AdaptivePoolingAllocator.Heap.KEPT_EMPTY_BYTES;
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            long filler = fillLeaving(1);
            try {
                for (long taken = 0; taken < released / 2; taken += POOLED_BUFFER_SIZE) {
                    ByteBuf buf = allocateOrFail(alloc, POOLED_BUFFER_SIZE);
                    stamp(buf, 1);
                    served.add(buf);
                }
            } finally {
                credit(filler);
            }
            assertEquals(used, alloc.usedDirectMemory(), "the buffers took no memory of their own");
            for (ByteBuf buf : served) {
                verify(buf, 1);
            }
            jfr.stop();
            assertEquals(0, jfr.events(PageStoreMapEvent.NAME).size(), "a region was mapped");
            assertEquals(0, jfr.events(PageStoreUnmapEvent.NAME).size(), "a region was given back");
            assertEquals(0, jfr.events(PageStoreReclaimEvent.NAME).size(), "the limit refused a charge");
        } finally {
            releaseAll(served);
            releaseAll(kept);
        }
        alloc.close();
        assertCredited(base);
    }

    /**
     * As {@link #theFreeSlicesOfAPartlyUsedSegmentServeAnotherKindAtTheLimit}, with mapped regions, where a segment's
     * free slices stay committed until the purge: they serve the larger kind as they are, with nothing charged and no
     * purge, where taking memory of its own would be refused by the limit and purge them first.
     */
    @Test
    void theFreeCommittedSlicesOfAPartlyUsedSegmentServeAnotherKindAtTheLimit(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(true);
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        SizeClassTable table = new SizeClassTable(config);
        int slots = table.slots[SizeClassTable.sizeClassIndex(1024)];
        List<ByteBuf> kept = new ArrayList<ByteBuf>();
        List<ByteBuf> rest = new ArrayList<ByteBuf>();
        List<ByteBuf> served = new ArrayList<ByteBuf>();
        for (int i = 0; i < 8 * config.slicesPerSegment() * slots; i++) {
            // The first buffer of the first chunk of each segment: the one chunk that keeps the segment in use.
            (i % (config.slicesPerSegment() * slots) == 0 ? kept : rest).add(alloc.directBuffer(1024));
        }
        long used = alloc.usedDirectMemory();
        releaseAll(rest);
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            long filler = fillLeaving(1);
            try {
                for (long taken = 0; taken < used / 4; taken += POOLED_BUFFER_SIZE) {
                    ByteBuf buf = allocateOrFail(alloc, POOLED_BUFFER_SIZE);
                    stamp(buf, 1);
                    served.add(buf);
                }
            } finally {
                credit(filler);
            }
            assertEquals(used, alloc.usedDirectMemory(), "the buffers took no memory of their own");
            for (ByteBuf buf : served) {
                verify(buf, 1);
            }
            jfr.stop();
            assertEquals(0, jfr.events(PageStorePurgeEvent.NAME).size(), "the free slices were purged");
            assertEquals(0, jfr.events(PageStoreReclaimEvent.NAME).size(), "the limit refused a charge");
        } finally {
            releaseAll(served);
            releaseAll(kept);
        }
        alloc.close();
        assertCredited(base);
    }

    /**
     * As {@link #aChargeTheLimitRefusesPurgesWhatIsFreeAndIsTriedAgain}, for regions of one segment: the segments the
     * stripe's empty chunks pin are given back once the stripe gives those chunks up, and an allocation of its own
     * (above a segment, which regions of one segment never hold) is charged and served; an unmap was recorded.
     */
    @Test
    void aChargeTheLimitRefusesGivesBackTheSegmentsNothingUses(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        long base = PlatformDependent.usedDirectMemory();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = allocator(false);
            int segment = Geometry.DEFAULTS.direct.segmentSize;
            releaseChunksOfTheLargerKind(alloc);
            long filler = fillLeaving(1);
            try {
                ByteBuf served = allocateOrFail(alloc, segment + 1);
                stamp(served, 1);
                verify(served, 1);
                served.release();
            } finally {
                credit(filler);
            }
            jfr.stop();
            assertTrue(jfr.events(PageStoreUnmapEvent.NAME).size() > 0, "no segment was given back");
            alloc.close();
            assertCredited(base);
        }
    }

    /**
     * The empty chunks a size class keeps queued are charged to the limit and no purge reaches them while the heap
     * holds them: a charge the limit refuses, one byte short, when the thread that allocates holds its stripe (the
     * allocator's one stripe, as every plain thread does), gives them back, and the buffer is served.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aChargeTheLimitRefusesGivesBackTheEmptyChunksOfTheCallersStripe(boolean mapped) {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        keepEmptyChunks(alloc);
        long filler = fillLeaving(1);
        try {
            ByteBuf served = allocateOrFail(alloc, 1024);
            stamp(served, 1);
            verify(served, 1);
            served.release();
        } finally {
            credit(filler);
        }
        alloc.close();
        assertCredited(base);
    }

    /**
     * As {@link #aChargeTheLimitRefusesGivesBackTheEmptyChunksOfTheCallersStripe}, for a thread with a heap of its own,
     * which owns it and holds no stripe: its own heap gives its empty chunks back.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aChargeTheLimitRefusesGivesBackTheEmptyChunksOfTheCallersOwnHeap(boolean mapped) throws Exception {
        assumeThreadLocalHeaps();
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        runOnThread(true, () -> {
            keepEmptyChunks(alloc);
            long filler = fillLeaving(1);
            try {
                ByteBuf served = allocateOrFail(alloc, 1024);
                stamp(served, 1);
                verify(served, 1);
                served.release();
            } finally {
                credit(filler);
            }
        });
        alloc.close();
        assertCredited(base);
    }

    /**
     * As {@link #aChargeTheLimitRefusesGivesBackTheEmptyChunksOfTheCallersOwnHeap}, for a buffer of its own: one byte
     * above the largest size class, which low-memory mode does not pool, whose refused charge reaches the store through
     * no heap, so the reclaim finds the heap of the calling thread itself.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedBufferOfItsOwnGivesBackTheEmptyChunksOfTheCallersOwnHeap(boolean mapped) throws Exception {
        assumeTrue(AdaptivePoolingAllocator.IS_LOW_MEM && AdaptivePoolingAllocator.THREAD_LOCAL_HEAPS,
                "low-memory mode with thread-local heaps only");
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        runOnThread(true, () -> {
            keepEmptyChunks(alloc);
            long filler = fillLeaving(1);
            try {
                ByteBuf served = allocateOrFail(alloc, AdaptivePoolingAllocator.LOW_MEM_MAX_SIZE_CLASS + 1);
                stamp(served, 1);
                verify(served, 1);
                served.release();
            } finally {
                credit(filler);
            }
        });
        alloc.close();
        assertCredited(base);
    }

    /**
     * A charge the limit refuses while another thread is the purger, inside a purge call, is served: the reclaim runs
     * next to the purger, without waiting for it, gives back the empty chunks of the stripe and purges the free slices
     * the purger does not hold, and a reclaim event says it ran alongside. The purger is held in its purge call until
     * the other thread has its buffer, so a reclaim that waited for the purger would never end.
     */
    // A hang guard only: what the test checks is that the reclaim does not wait for the purger, which waits for the
    // other thread in its purge call; a reclaim that waited would hang the two.
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aChargeTheLimitRefusesWhileAnotherThreadPurgesIsServed(@TempDir Path dir) throws Exception {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        long base = PlatformDependent.usedDirectMemory();
        AtomicReference<HookedRegionSource> source = new AtomicReference<HookedRegionSource>();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, a -> {
                source.set(new HookedRegionSource(a));
                return source.get();
            });
            int segment = Geometry.DEFAULTS.direct.segmentSize;
            releaseChunksOfTheLargerKind(alloc);
            ticker.advance(2, TimeUnit.HOURS);
            AtomicBoolean done = new AtomicBoolean();
            source.get().onPurge(() -> {
                if (!done.compareAndSet(false, true)) {
                    return;
                }
                long filler = fillLeaving(1);
                try {
                    jfr.runOnThread(false, () -> {
                        ByteBuf served = allocateOrFail(alloc, 1024);
                        stamp(served, 1);
                        verify(served, 1);
                        served.release();
                    });
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                } finally {
                    credit(filler);
                }
            });
            // Above a segment, the allocation runs the purge holding no stripe: the other thread can take it.
            jfr.runOnThread(false, () -> alloc.directBuffer(segment + 1).release());
            source.get().onPurge(null);
            source.get().assertNoHookFailure();
            assertTrue(done.get(), "the purge call was never reached");
            jfr.stop();
            List<RecordedEvent> reclaims = jfr.events(PageStoreReclaimEvent.NAME);
            assertEquals(1, reclaims.size(), "one reclaim was recorded");
            assertTrue(reclaims.get(0).getBoolean("alongside"), "the reclaim did not run next to the purger");
            assertTrue(reclaims.get(0).getLong("length") > 0, "the reclaim gave nothing back");
            alloc.close();
            assertCredited(base);
        }
    }

    /**
     * With every byte the allocator holds in use, a charge the limit refuses still throws
     * {@link OutOfDirectMemoryError}, changes nothing, and the allocator serves a buffer of the same kind again once
     * one is released.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aChargeTheLimitRefusesWithNothingFreeStillThrows(boolean mapped) {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        // A whole segment: no free slice beside it for a smaller buffer to take.
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        ByteBuf live = alloc.directBuffer(segment);
        stamp(live, 1);
        long used = alloc.usedDirectMemory();
        long filler = fillLeaving(1);
        try {
            assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(1024));
            assertEquals(used, alloc.usedDirectMemory(), "the failed allocation took nothing");
            verify(live, 1);
            live.release();
            ByteBuf again = allocateOrFail(alloc, segment);
            assertEquals(used, alloc.usedDirectMemory(), "the released segment serves, and charges nothing");
            again.release();
        } finally {
            credit(filler);
        }
        alloc.close();
        assertCredited(base);
    }

    /**
     * What the store reclaims for: Netty's own error, and the JDK's for a direct buffer, in the words of every JDK it
     * runs on; not the Java heap's, nor an error without a message. A reclaim serves Netty's error whatever the
     * regions, and the JDK's only while the regions are one segment each, since mapped regions hold nothing the JDK
     * reserved.
     */
    @Test
    void onlyAFailureOfTheDirectMemoryLimitIsReclaimedFor() {
        long filler = fillLeaving(1);
        try {
            OutOfDirectMemoryError netty = assertThrows(OutOfDirectMemoryError.class,
                    () -> PlatformDependent.incrementMemoryCounter(2));
            assertTrue(PageStore.isDirectMemoryLimit(netty));
            assertTrue(PageStore.reclaimCanServe(netty, false));
            assertTrue(PageStore.reclaimCanServe(netty, true));
        } finally {
            credit(filler);
        }
        OutOfMemoryError cannotReserve = new OutOfMemoryError(
                "Cannot reserve 4096 bytes of direct buffer memory (allocated: 1, limit: 2)");
        OutOfMemoryError direct = new OutOfMemoryError("Direct buffer memory");
        assertTrue(PageStore.isDirectMemoryLimit(cannotReserve));
        assertTrue(PageStore.isDirectMemoryLimit(direct));
        assertFalse(PageStore.isDirectMemoryLimit(new OutOfMemoryError("Java heap space")));
        assertFalse(PageStore.isDirectMemoryLimit(new OutOfMemoryError()));
        assertTrue(PageStore.reclaimCanServe(cannotReserve, false));
        assertTrue(PageStore.reclaimCanServe(direct, false));
        assertFalse(PageStore.reclaimCanServe(cannotReserve, true));
        assertFalse(PageStore.reclaimCanServe(direct, true));
        for (boolean mapped : new boolean[] {false, true}) {
            assertFalse(PageStore.reclaimCanServe(new OutOfMemoryError("Java heap space"), mapped));
            assertFalse(PageStore.reclaimCanServe(new OutOfMemoryError(), mapped));
        }
    }

    /**
     * Buffers of the larger page kind, enough to fill more chunks than a heap keeps empty, all released: the chunks
     * beyond the kept bytes gave their spans back to the store, the others stay queued, empty, in the stripe.
     */
    private static void releaseChunksOfTheLargerKind(AdaptiveByteBufAllocator alloc) {
        SizeClassTable table = new SizeClassTable(Geometry.DEFAULTS.direct);
        int slots = table.slots[SizeClassTable.sizeClassIndex(POOLED_BUFFER_SIZE)];
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        for (int i = 0; i < (chunksKept() + 3) * slots; i++) {
            held.add(alloc.directBuffer(POOLED_BUFFER_SIZE));
        }
        releaseAll(held);
    }

    /**
     * Fills 8 segments with chunks of 1 KiB buffers and keeps the first buffer of every other chunk: the chunks between
     * are released, and their slices, committed, are free, one by one. Returns the kept buffers.
     */
    private static List<ByteBuf> scatterFreeSlices(AdaptiveByteBufAllocator alloc) {
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        int slots = new SizeClassTable(config).slots[SizeClassTable.sizeClassIndex(1024)];
        List<ByteBuf> kept = new ArrayList<ByteBuf>();
        List<ByteBuf> rest = new ArrayList<ByteBuf>();
        for (int i = 0; i < 8 * config.slicesPerSegment() * slots; i++) {
            int chunk = i / slots;
            ((i % slots == 0 && chunk % 2 == 0) ? kept : rest).add(alloc.directBuffer(1024));
        }
        releaseAll(rest);
        return kept;
    }

    /** The buffer, or an {@link AssertionError}: an {@link OutOfMemoryError} would end the whole JUnit run. */
    private static ByteBuf allocateOrFail(AdaptiveByteBufAllocator alloc, int size) {
        try {
            return alloc.directBuffer(size);
        } catch (OutOfDirectMemoryError e) {
            throw new AssertionError("the limit refused a charge while the store held free memory", e);
        }
    }

    /**
     * Charges the limit on top of what is used, unchecked: frees elsewhere credit only what they charged, so the
     * counter stays past the limit until {@link #credit}.
     */
    private static long overfill() {
        long filler = PlatformDependent.maxDirectMemory();
        // Charged as a negative credit: incrementMemoryCounter throws past the limit.
        for (long left = filler; left > 0; left -= Integer.MAX_VALUE) {
            PlatformDependent.decrementMemoryCounter((int) -Math.min(left, Integer.MAX_VALUE));
        }
        return filler;
    }

    /** Charges the counter, unchecked, until {@code room} bytes are left under the limit; returns what it charged. */
    private static long fillLeaving(long room) {
        long filler = PlatformDependent.maxDirectMemory() - PlatformDependent.usedDirectMemory() - room;
        assertTrue(filler > 0, "the counter is past the limit already");
        for (long left = filler; left > 0; left -= Integer.MAX_VALUE) {
            PlatformDependent.decrementMemoryCounter((int) -Math.min(left, Integer.MAX_VALUE));
        }
        return filler;
    }

    private static void credit(long bytes) {
        for (long left = bytes; left > 0; left -= Integer.MAX_VALUE) {
            PlatformDependent.decrementMemoryCounter((int) Math.min(left, Integer.MAX_VALUE));
        }
    }
}
