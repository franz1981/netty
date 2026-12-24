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
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static io.netty.incubator.allocator.BufferChecks.assertDisjoint;
import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.PageStoreAllocators.allocateOrFail;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeDirectMemoryCounted;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static io.netty.incubator.allocator.PageStoreAllocators.credit;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.fillLeaving;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static io.netty.incubator.allocator.TestThreads.start;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** The allocator's direct memory against Netty's counter: charged by what it uses, credited by its close. */
@Isolated("Fills PlatformDependent's direct memory counter up to its limit, which concurrent allocations would hit")
final class DirectMemoryChargeTest {
    private static final int SEGMENTS = 3;
    private static final long WATCHDOG_SECONDS = 60;

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @BeforeEach
    void counted() {
        assumeDirectMemoryCounted();
    }

    private AdaptiveByteBufAllocator allocator(boolean mapped) {
        if (mapped) {
            assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
            return newAllocator(closer, ticker, Geometry.DEFAULTS, mmapWhereLinked());
        }
        return newAllocator(closer, ticker, Geometry.DEFAULTS, null);
    }

    /** The counter is charged exactly by what the allocator reports, also when released memory serves again. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void directMemoryIsChargedByWhatIsUsedAndCreditedByTheClose(boolean mapped) {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        ByteBuf small = alloc.directBuffer(1024);
        ByteBuf medium = alloc.directBuffer(100_000);
        long used = alloc.usedDirectMemory();
        assertTrue(used > 0);
        assertEquals(base + used, PlatformDependent.usedDirectMemory(), "two buffers");
        small.release();
        medium.release();
        ByteBuf again = alloc.directBuffer(1024);
        ByteBuf againMedium = alloc.directBuffer(100_000);
        assertEquals(used, alloc.usedDirectMemory(), "released memory serves the same buffers");
        assertEquals(base + used, PlatformDependent.usedDirectMemory(), "the same two buffers again");
        again.release();
        againMedium.release();
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory());
        assertEquals(base, PlatformDependent.usedDirectMemory(), "not credited");
    }

    /** With the counter full, a refused allocation and a failed growth change nothing, and the allocator recovers. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedAllocationAndAFailedGrowthChangeNothingAndTheAllocatorRecovers(boolean mapped) throws Exception {
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        ByteBuf[] kept = new ByteBuf[2];
        runOnThread(true, () -> {
            for (int i = 0; i < kept.length; i++) {
                kept[i] = alloc.directBuffer(1024);
                kept[i].setLong(0, i + 1).setLong(1024 - 8, ~(i + 1));
            }
        });
        runOnThread(true, () -> {
            long used = alloc.usedDirectMemory();
            long filler = fillLeaving(1);
            try {
                assertThrows(OutOfDirectMemoryError.class, () -> alloc.directBuffer(segment));
                assertEquals(used, alloc.usedDirectMemory(), "the refused allocation took memory");
                assertThrows(OutOfDirectMemoryError.class, () -> kept[0].capacity(segment));
                assertEquals(1024, kept[0].capacity());
                assertEquals(used, alloc.usedDirectMemory(), "the failed growth took memory");
            } finally {
                credit(filler);
            }
            // a slot the failed growth gave away would be handed out again, over the buffer
            List<ByteBuf> others = new ArrayList<ByteBuf>();
            for (int i = 0; i < 256; i++) {
                others.add(alloc.directBuffer(1024));
                others.get(i).setLong(0, 10 + i).setLong(1024 - 8, ~(10 + i));
            }
            others.add(kept[0]);
            assertDisjoint(others);
            verifySentinel(kept[0], 1);
            others.remove(others.size() - 1);
            for (int i = 0; i < others.size(); i++) {
                verifySentinel(others.get(i), 10 + i);
            }
            releaseAll(others);
            kept[0].release();
        });
        ByteBuf more = alloc.directBuffer(segment);
        more.setLong(0, 3).setLong(segment - 8, ~3L);
        verifySentinel(more, 3);
        verifySentinel(kept[1], 2);
        assertEquals(base + alloc.usedDirectMemory(), PlatformDependent.usedDirectMemory(), "after the recovery");
        more.release();
        kept[1].release();
        alloc.close();
        assertEquals(base, PlatformDependent.usedDirectMemory(), "not credited");
    }

    enum Caller {
        STRIPE, OWN_HEAP
    }

    static Stream<Arguments> callers() {
        List<Arguments> callers = new ArrayList<Arguments>();
        for (boolean mapped : new boolean[] {false, true}) {
            for (Caller caller : Caller.values()) {
                callers.add(Arguments.of(mapped, caller));
            }
        }
        return callers.stream();
    }

    /** A refused charge is served by the empty chunks the caller's heap kept. */
    @ParameterizedTest(name = "mapped {0}, caller {1}")
    @MethodSource("callers")
    void aRefusedChargeIsServedByGivingBackWhatTheCallersHeapKeptEmpty(boolean mapped, Caller caller)
            throws Exception {
        if (caller == Caller.OWN_HEAP) {
            assumeThreadLocalHeaps();
        }
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        runOnThread(caller == Caller.OWN_HEAP, () -> {
            long target = (long) SEGMENTS * segment;
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            while (alloc.usedDirectMemory() < target) {
                assertTrue(held.size() < target / 1024, "used memory is below the bytes of the live buffers");
                held.add(alloc.directBuffer(1024));
            }
            releaseAll(held);
            long filler = fillLeaving(1);
            List<ByteBuf> served = new ArrayList<ByteBuf>();
            try {
                for (int left = SEGMENTS; left > 0;) {
                    int segments = left >= 2 && !served.isEmpty() ? 2 : 1;
                    ByteBuf buf = allocateOrFail(alloc, segments * segment);
                    buf.setLong(0, served.size() + 1).setLong(buf.capacity() - 8, ~(served.size() + 1));
                    served.add(buf);
                    left -= segments;
                }
                for (int i = 0; i < served.size(); i++) {
                    verifySentinel(served.get(i), i + 1);
                }
            } finally {
                releaseAll(served);
                credit(filler);
            }
            if (mapped) {
                AdaptiveByteBufAllocator spans = allocator(true);
                List<ByteBuf> live = new ArrayList<ByteBuf>();
                keepOneChunkEmpty(spans, live);
                long spansFiller = fillLeaving(1);
                try {
                    ByteBuf buf = allocateOrFail(spans, 2048);
                    buf.setLong(0, 1).setLong(2048 - 8, ~1L);
                    verifySentinel(buf, 1);
                    buf.release();
                } finally {
                    releaseAll(live);
                    credit(spansFiller);
                }
                spans.close();
            }
        });
        alloc.close();
        assertEquals(base, PlatformDependent.usedDirectMemory(), "not credited");
    }

    /** With no clock step and no free that arms a purge, the limit still finds the chunks ended threads emptied. */
    @ParameterizedTest(name = "mapped {0}")
    @ValueSource(booleans = {false, true})
    void atTheLimitTheEmptiedChunksOfEndedThreadsAreGivenBack(boolean mapped) throws Exception {
        assumeThreadLocalHeaps();
        long base = PlatformDependent.usedDirectMemory();
        AdaptiveByteBufAllocator alloc = allocator(mapped);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        long target = (long) SEGMENTS * segment;
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        try {
            runOnThread(true, () -> {
                while (alloc.usedDirectMemory() < target) {
                    assertTrue(held.size() < target / 1024, "used memory is below the bytes of the live buffers");
                    held.add(alloc.directBuffer(1024));
                }
            });
        } finally {
            releaseAll(held);
        }
        long filler = fillLeaving(1);
        List<ByteBuf> served = new ArrayList<ByteBuf>();
        try {
            for (int i = 0; i < SEGMENTS; i++) {
                served.add(allocateOrFail(alloc, segment));
            }
        } finally {
            releaseAll(served);
            credit(filler);
        }
        alloc.close();
        assertEquals(base, PlatformDependent.usedDirectMemory(), "not credited");
    }

    /** A refused charge is served while another thread is inside a purge. */
    @Test
    void aChargeTheLimitRefusesWhileAnotherThreadPurgesIsServed() throws Exception {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        HookedRegionSource[] source = new HookedRegionSource[1];
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, a -> {
            source[0] = new HookedRegionSource(a);
            return source[0];
        });
        long base = PlatformDependent.usedDirectMemory();
        List<ByteBuf> live = new ArrayList<ByteBuf>();
        keepOneChunkEmpty(alloc, live);
        releaseAll(live.subList(0, live.size() / 2));
        ticker.advance(2, TimeUnit.HOURS);
        AtomicBoolean entered = new AtomicBoolean();
        CountDownLatch inPurge = new CountDownLatch(1);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch reclaimed = new CountDownLatch(1);
        source[0].onPurge(() -> {
            if (entered.compareAndSet(false, true)) {
                inPurge.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        TestThreads.Started purger = start(false, () -> alloc.directBuffer(Geometry.DEFAULTS.direct.segmentSize + 1)
                .release());
        TestThreads.Started reclaimer = null;
        long filler = 0;
        try {
            assertTrue(inPurge.await(WATCHDOG_SECONDS, TimeUnit.SECONDS), "the purge call was never reached");
            filler = fillLeaving(1);
            reclaimer = start(false, () -> {
                ByteBuf buf = allocateOrFail(alloc, 2048);
                buf.setLong(0, 1).setLong(2048 - 8, ~1L);
                verifySentinel(buf, 1);
                buf.release();
                reclaimed.countDown();
            });
            assertTrue(reclaimed.await(WATCHDOG_SECONDS, TimeUnit.SECONDS),
                    "the refused charge was not served while the purger was held");
        } finally {
            credit(filler);
            gate.countDown();
            try {
                if (reclaimer != null) {
                    reclaimer.join();
                }
            } finally {
                try {
                    purger.join();
                } finally {
                    source[0].onPurge(null);
                    releaseAll(live);
                    alloc.close();
                }
            }
        }
        source[0].assertNoHookFailure();
        assertEquals(base, PlatformDependent.usedDirectMemory(), "not credited");
    }

    /** Fills several slices, then allocates and releases a buffer of another size, which leaves a chunk empty. */
    private static void keepOneChunkEmpty(AdaptiveByteBufAllocator alloc, List<ByteBuf> live) {
        long target = 8L * Geometry.DEFAULTS.direct.sliceSize;
        while (alloc.usedDirectMemory() < target) {
            assertTrue(live.size() < target / 4096, "used memory is below the bytes of the live buffers");
            live.add(alloc.directBuffer(4096));
        }
        alloc.directBuffer(1024).release();
    }

    private static void verifySentinel(ByteBuf buf, long seed) {
        assertEquals(seed, buf.getLong(0));
        assertEquals(~seed, buf.getLong(buf.capacity() - 8));
    }
}
