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
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.PageStoreAllocators.POOLED_BUFFER_SIZE;
import static io.netty.incubator.allocator.PageStoreAllocators.assumePooled;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** What {@code usedDirectMemory()} and {@code usedHeapMemory()} report: live memory, reuse, the purge, the close. */
class PageStoreAccountingTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    /** What is used covers every live buffer's capacity, and a second round of the same buffers takes no more. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void usedMemoryCoversTheLiveBuffersAndAnotherRoundTakesNoMore(Memory kind) {
        int segment = kind.config().segmentSize;
        int[] sizes = {1, 1024, 5 * kind.config().sliceSize, segment, segment + 1};
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, kind);
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        long firstRound = 0;
        try {
            for (int round = 0; round < 2; round++) {
                long capacity = 0;
                for (int size : sizes) {
                    ByteBuf buf = kind.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size);
                    live.add(buf);
                    capacity += buf.capacity();
                    long used = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
                    assertTrue(used >= capacity, "used " + used + " is below the live " + capacity + " bytes");
                }
                long used = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
                if (round == 0) {
                    firstRound = used;
                } else {
                    assertTrue(used <= firstRound, "the second round took memory");
                }
                releaseAll(live);
            }
        } finally {
            releaseAll(live);
        }
    }

    static Stream<Arguments> rounds() {
        List<Arguments> rounds = new ArrayList<Arguments>();
        for (Memory kind : Memory.values()) {
            for (boolean threadLocal : new boolean[] {true, false}) {
                for (boolean remote : new boolean[] {false, true}) {
                    rounds.add(Arguments.of(kind, threadLocal, remote));
                }
            }
        }
        return rounds.stream();
    }

    /** Buffers released by the owner or by another thread are the memory the same round takes again. */
    @ParameterizedTest(name = "{0}, thread-local heap {1}, released by another thread {2}")
    @MethodSource("rounds")
    void aSecondRoundAfterTheReleasesNeedsNoMoreMemory(Memory kind, boolean threadLocal, boolean remote)
            throws Exception {
        if (threadLocal) {
            assumeThreadLocalHeaps();
        }
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, kind);
        int count = 3 * kind.config().segmentSize / 1024;
        long[] firstRound = new long[1];
        runOnThread(threadLocal, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            for (int pass = 0; pass < 2; pass++) {
                for (int i = 0; i < count; i++) {
                    live.add(kind.direct ? alloc.directBuffer(1024) : alloc.heapBuffer(1024));
                }
                long used = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
                if (pass == 0) {
                    firstRound[0] = used;
                } else {
                    assertEquals(firstRound[0], used, "the second round took memory");
                }
                List<ByteBuf> released = new ArrayList<ByteBuf>(live);
                live.clear();
                if (remote) {
                    runOnThread(false, () -> releaseAll(released));
                } else {
                    releaseAll(released);
                }
            }
        });
        assertEquals(firstRound[0], kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory(),
                "the releases changed what is used");
    }

    /** With nothing live, the close gives back everything, and closing again is harmless. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void closeReturnsEverything(Memory kind) throws Exception {
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, kind);
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        for (int size : new int[] {100, 5000, 300_000, kind.config().segmentSize, kind.config().segmentSize + 1}) {
            live.add(kind.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size));
        }
        runOnThread(false, () -> live.add(kind.direct ? alloc.directBuffer(2000) : alloc.heapBuffer(2000)));
        assertTrue((kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory()) > 0);
        releaseAll(live);
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertEquals(0, alloc.usedHeapMemory());
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertEquals(0, alloc.usedHeapMemory());
    }

    /** Whole segments released go back after the purge delay and not before, and a live one keeps its bytes. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void releasedMemoryGoesBackAfterThePurgeDelayAndNotBefore(Memory kind) {
        int segment = kind.config().segmentSize;
        assumePooled(segment);
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, kind);
        ByteBuf live = kind.direct ? alloc.directBuffer(segment) : alloc.heapBuffer(segment);
        live.setLong(0, 1).setLong(segment - 8, -1);
        List<ByteBuf> idle = new ArrayList<ByteBuf>();
        try {
            for (int i = 0; i < 4; i++) {
                idle.add(kind.direct ? alloc.directBuffer(segment) : alloc.heapBuffer(segment));
            }
            long full = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
            releaseAll(idle);
            Runnable use = pooledBuffers(alloc, kind.direct);
            for (int i = 0; i < 4; i++) {
                use.run();
            }
            assertEquals(full, kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory(),
                    "memory was given back before the purge delay");
            useUntilQuiet(alloc, ticker, use);
            long after = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
            assertTrue(after < full, "the released memory was never given back");
            assertTrue(after >= segment, "the live buffer's memory was given back");
            assertEquals(1, live.getLong(0));
            assertEquals(-1, live.getLong(segment - 8));
        } finally {
            releaseAll(idle);
            live.release();
        }
    }

    /** What stays committed once many size classes emptied does not grow with the buffers released. */
    @ParameterizedTest(name = "thread-local heap {0}")
    @ValueSource(booleans = {true, false})
    void memoryLeftCommittedAfterManyClassesEmptiedDoesNotGrowWithTheBuffersReleased(boolean threadLocal)
            throws Exception {
        if (threadLocal) {
            assumeThreadLocalHeaps();
        }
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        long few = leftCommittedAfterReleasing(threadLocal, 2 * 1024 * 1024);
        long many = leftCommittedAfterReleasing(threadLocal, 8 * 1024 * 1024);
        assertTrue(many <= few, many + " bytes are left after the larger batches, " + few + " after the smaller");
    }

    private long leftCommittedAfterReleasing(boolean threadLocal, int bytes) throws Exception {
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Memory.DIRECT_MAPPED);
        long[] left = new long[1];
        runOnThread(threadLocal, () -> {
            List<ByteBuf> pinned = new ArrayList<ByteBuf>();
            List<ByteBuf> churned = new ArrayList<ByteBuf>();
            for (int size : new int[] {1024, 4096, 16_896}) {
                for (int i = 0; i < bytes / size; i++) {
                    churned.add(alloc.directBuffer(size));
                }
                pinned.add(churned.remove(churned.size() - 1));
            }
            releaseAll(churned);
            useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true));
            left[0] = alloc.usedDirectMemory();
            releaseAll(pinned);
        });
        alloc.close();
        return left[0];
    }

    /** Memory falls once one size's buffers are released and the clock moves while another size allocates. */
    @ParameterizedTest
    @CsvSource({"DIRECT_MALLOC,true", "DIRECT_MALLOC,false", "HEAP,true", "HEAP,false"})
    void releasingOneSizeAndAllocatingAnotherGivesTheIdleMemoryBack(Memory kind, boolean threadLocal) throws Exception {
        if (threadLocal) {
            assumeThreadLocalHeaps();
        }
        int segment = kind.config().segmentSize;
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, kind);
        runOnThread(threadLocal, () -> {
            List<ByteBuf> idle = new ArrayList<ByteBuf>();
            List<ByteBuf> kept = new ArrayList<ByteBuf>();
            try {
                for (int i = 0; i < 2 * segment / 1024; i++) {
                    idle.add(kind.direct ? alloc.directBuffer(1024) : alloc.heapBuffer(1024));
                }
                for (int i = 0; i < 2 * segment / POOLED_BUFFER_SIZE; i++) {
                    ByteBuf buf = kind.direct ? alloc.directBuffer(POOLED_BUFFER_SIZE)
                            : alloc.heapBuffer(POOLED_BUFFER_SIZE);
                    buf.setLong(0, i + 1).setLong(buf.capacity() - 8, ~(i + 1));
                    kept.add(buf);
                }
                long peak = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
                releaseAll(idle);
                Runnable use = pooledBuffers(alloc, kind.direct);
                long after = peak;
                // allocation and clock progress go on until the memory falls; the step ceiling only ends a failure
                for (int steps = 0; after >= peak && steps < 1000; steps++) {
                    ticker.advance(2, TimeUnit.HOURS);
                    use.run();
                    after = kind.direct ? alloc.usedDirectMemory() : alloc.usedHeapMemory();
                }
                assertTrue(after < peak, "the idle size's memory was not given back: " + after + " of " + peak);
                for (int i = 0; i < kept.size(); i++) {
                    assertEquals(i + 1, kept.get(i).getLong(0));
                    assertEquals(~(i + 1), kept.get(i).getLong(kept.get(i).capacity() - 8));
                }
            } finally {
                releaseAll(idle);
                releaseAll(kept);
            }
        });
    }

    /** A purge that fails at a release does not throw: the memory stays counted and is not charged twice. */
    @Test
    void aFailedPurgeAtReleaseIsNotThrownAndKeepsTheMemoryCounted() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        HookedRegionSource[] source = new HookedRegionSource[1];
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.TWO_MIB_SEGMENTS, a -> {
            source[0] = new HookedRegionSource(a);
            return source[0];
        });
        int size = Geometry.TWO_MIB_SEGMENTS.direct.regionSize;
        ByteBuf buf = alloc.directBuffer(size);
        long held = alloc.usedDirectMemory();
        source[0].failNextPurge();
        buf.release();
        assertEquals(held, alloc.usedDirectMemory(), "memory that was not given back is still in use");
        ByteBuf again = alloc.directBuffer(size);
        try {
            assertEquals(held, alloc.usedDirectMemory(), "charged twice");
            again.setLong(0, 3).setLong(size - 8, -3);
            assertEquals(3, again.getLong(0));
            assertEquals(-3, again.getLong(size - 8));
        } finally {
            again.release();
        }
        assertEquals(0, alloc.usedDirectMemory());
        source[0].assertNoHookFailure();
    }
}
