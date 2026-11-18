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
import io.netty.incubator.allocator.AdaptivePoolingAllocator.Heap;
import io.netty.incubator.allocator.AdaptivePoolingAllocator.SizeClassMagazine;
import io.netty.incubator.allocator.PageStoreAllocators.Geometry;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import static io.netty.incubator.allocator.AdaptivePoolingAllocator.THREAD_LOCAL_HEAPS;
import static io.netty.incubator.allocator.BufferChecks.assertDisjoint;
import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** What a heap keeps of the chunks that empty, any class; {@code stripe}: the same on a stripe. */
public class KeptEmptyChunksTest {
    private static final int[] SIZES = {1024, 4096, PageStoreAllocators.POOLED_BUFFER_SIZE};
    private static final int BUFFERS_PER_SIZE = 600;
    private static final int SIZE = 4096;

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    /** Buffers of several classes, released in part and allocated again: each keeps its contents, none overlaps. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void buffersOfSeveralClassesKeepTheirContentsAcrossReleases(boolean stripe) throws Throwable {
        assumeFalse(!stripe && !THREAD_LOCAL_HEAPS, "no thread-local heaps in this mode");
        final AdaptiveByteBufAllocator allocator = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        runOnThread(!stripe, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            Map<ByteBuf, Long> seeds = new IdentityHashMap<ByteBuf, Long>();
            for (int round = 0; round < 3; round++) {
                for (int size : SIZES) {
                    for (int i = 0; i < BUFFERS_PER_SIZE; i++) {
                        ByteBuf buf = allocator.heapBuffer(size);
                        long seed = seeds.size() + 1;
                        stamp(buf, seed, 0, size);
                        seeds.put(buf, seed);
                        live.add(buf);
                    }
                }
                assertDisjoint(live);
                // every third buffer stays: the chunks of every class empty or stay part used
                List<ByteBuf> released = new ArrayList<ByteBuf>();
                List<ByteBuf> kept = new ArrayList<ByteBuf>();
                for (int i = 0; i < live.size(); i++) {
                    (i % 3 == 0 ? kept : released).add(live.get(i));
                }
                releaseAll(released);
                for (ByteBuf buf : kept) {
                    verify(buf, seeds.get(buf), buf.capacity());
                }
                live = kept;
            }
            assertDisjoint(live);
            releaseAll(live);
        });
        allocator.close();
    }

    /** The same buffers allocated again after all were released take no more committed memory. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theSameBuffersAgainAfterAllWereReleasedCommitNoMoreMemory(boolean stripe) throws Throwable {
        assumeFalse(!stripe && !THREAD_LOCAL_HEAPS, "no thread-local heaps in this mode");
        final AdaptiveByteBufAllocator allocator = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        runOnThread(!stripe, () -> {
            List<ByteBuf> live = new ArrayList<ByteBuf>();
            allocateAll(allocator, live);
            long used = allocator.usedHeapMemory();
            releaseAll(live);
            allocateAll(allocator, live);
            assertEquals(used, allocator.usedHeapMemory(), "committed heap memory changed when the same buffers"
                    + " were allocated again after all were released");
            assertDisjoint(live);
            releaseAll(live);
        });
        allocator.close();
    }

    /** Mapped regions: with the last buffer of each size alive, the memory left after releasing the rest stays put. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void memoryLeftCommittedAfterManyClassesEmptiedDoesNotGrowWithTheBuffersReleased(boolean stripe) throws Throwable {
        assumeFalse(!stripe && !THREAD_LOCAL_HEAPS, "no thread-local heaps in this mode");
        assumeTrue(PageStoreAllocators.directRegionsAreMapped(), "mmap regions are not linked in this execution");
        long few = leftCommittedAfterReleasing(stripe, 1024 * 1024);
        long many = leftCommittedAfterReleasing(stripe, 3 * 1024 * 1024);
        assertTrue(many <= few, many + " bytes are left committed after releasing 3 MiB of buffers of each class, "
                + few + " after 1 MiB");
    }

    /** Mapped regions, one size: a class keeps empty chunks, up to its limit. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aClassKeepsItsEmptyChunksUpToTheLimits(boolean stripe) throws Throwable {
        assumeFalse(!stripe && !THREAD_LOCAL_HEAPS, "no thread-local heaps in this mode");
        assumeTrue(PageStoreAllocators.directRegionsAreMapped(), "mmap regions are not linked in this execution");
        int chunk = PageStoreAllocators.chunkSize(SIZE, Geometry.DEFAULTS.direct);
        long limit = (long) SizeClassMagazine.KEPT_EMPTY_MAX_CHUNKS * chunk;
        int rounds = (int) (Heap.KEPT_EMPTY_BYTES / limit) + 1;
        long pinnedOnly = leftCommittedOfOneSize(stripe, 1, rounds);
        long fewReleased = leftCommittedOfOneSize(stripe, 512 * 1024 / SIZE, rounds) - pinnedOnly;
        long manyReleased = leftCommittedOfOneSize(stripe, 5 * 1024 * 1024 / SIZE, rounds) - pinnedOnly;
        assertTrue(fewReleased > 0, "no empty chunk was kept after releasing 512 KiB of buffers");
        assertTrue(manyReleased <= limit, manyReleased + " bytes are kept empty after releasing 5 MiB, limit " + limit);
    }

    /** Memory left committed after {@code count} buffers of {@code SIZE} were allocated, all but the last released. */
    private long leftCommittedOfOneSize(boolean stripe, int count, int rounds) throws Throwable {
        final AdaptiveByteBufAllocator allocator =
                newAllocator(closer, ticker, Geometry.DEFAULTS, PageStoreAllocators.mmapWhereLinked());
        long[] left = new long[1];
        runOnThread(!stripe, () -> {
            List<ByteBuf> buffers = new ArrayList<ByteBuf>();
            // round after round: bytes a kept chunk was counted for are given back when it is taken again
            for (int round = 0; round < rounds; round++) {
                for (int i = 0; i < count; i++) {
                    buffers.add(allocator.directBuffer(SIZE));
                }
                if (round < rounds - 1) {
                    releaseAll(buffers);
                }
            }
            ByteBuf pinned = buffers.remove(buffers.size() - 1);
            releaseAll(buffers);
            // the class keeps allocating, so no decay finds it idle
            useUntilQuiet(allocator, ticker, () -> {
                for (int i = 0; i < 256; i++) {
                    allocator.directBuffer(SIZE).release();
                }
            });
            left[0] = allocator.usedDirectMemory();
            pinned.release();
        });
        allocator.close();
        return left[0];
    }

    /** Memory left committed once {@code bytes} of buffers of each of many classes were released but the last one. */
    private long leftCommittedAfterReleasing(boolean stripe, int bytes) throws Throwable {
        final AdaptiveByteBufAllocator allocator =
                newAllocator(closer, ticker, Geometry.DEFAULTS, PageStoreAllocators.mmapWhereLinked());
        long[] left = new long[1];
        runOnThread(!stripe, () -> {
            List<ByteBuf> pinned = new ArrayList<ByteBuf>();
            List<ByteBuf> churned = new ArrayList<ByteBuf>();
            for (int size = 1024; size <= 100_000; size += size / 8) {
                for (int i = 0; i < bytes / size; i++) {
                    churned.add(allocator.directBuffer(size));
                }
                // the last buffer of each size stays
                pinned.add(churned.remove(churned.size() - 1));
            }
            releaseAll(churned);
            useUntilQuiet(allocator, ticker, pooledBuffers(allocator, true));
            left[0] = allocator.usedDirectMemory();
            releaseAll(pinned);
        });
        allocator.close();
        return left[0];
    }

    private static void allocateAll(AdaptiveByteBufAllocator allocator, List<ByteBuf> into) {
        for (int size : SIZES) {
            for (int i = 0; i < BUFFERS_PER_SIZE; i++) {
                into.add(allocator.heapBuffer(size));
            }
        }
    }
}
