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
import io.netty.incubator.allocator.AdaptivePoolingAllocator.SizeClassMagazine;
import io.netty.incubator.allocator.PageStoreAllocators.Geometry;
import io.netty.incubator.allocator.PageStoreAllocators.Memory;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;
import jdk.jfr.consumer.RecordedEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.netty.incubator.allocator.BufferChecks.assertDisjoint;
import static io.netty.incubator.allocator.BufferChecks.overlaps;
import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.BufferChecks.slotLength;
import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.assumePooled;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static io.netty.incubator.allocator.PageStoreAllocators.fillKeptEmptyBytes;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.useUntilQuiet;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static io.netty.incubator.allocator.PageStoreAllocators.wholeSegments;
import static io.netty.incubator.allocator.TestThreads.runOnThread;
import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The races of the purge and of the addition of a region, made to happen once each, at the same point every time: a
 * region source of the test runs a callback inside the purge call and inside the mapping of a region, and the callback
 * starts the racing thread and joins it, so the two sides meet there on any number of cores. What each outcome is
 * asserted on is the buffers, the metrics and the JFR events.
 */
// A hang guard only. What the tests check is that an allocation or a release does not wait for a purge or for a region
// being added: if one did, it would wait for the thread that joins it, and this is how the test would end.
@Timeout(value = 2, unit = TimeUnit.MINUTES)
@EnabledForJreRange(min = JRE.JAVA_11)
@Isolated("A recording takes the page store events of every thread, and on JDK 11 Flight Recorder loses a recording's "
        + "data when other tests allocate meanwhile")
class PageStoreRaceTest {
    private static final int SIZE = 4096;
    private static final int SLOTS =
            new SizeClassTable(Geometry.SMALL_REGIONS.direct).slots[SizeClassTable.sizeClassIndex(SIZE)];

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @TempDir
    Path dir;

    private final AtomicReference<HookedRegionSource> source = new AtomicReference<HookedRegionSource>();

    @AfterEach
    void noHookFailed() {
        HookedRegionSource hooked = source.get();
        if (hooked != null) {
            hooked.assertNoHookFailure();
        }
    }

    private AdaptiveByteBufAllocator allocator(Geometry geometry) {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        return newAllocator(closer, ticker, geometry, a -> {
            source.set(new HookedRegionSource(a));
            return source.get();
        });
    }

    private static void assumeJfr() {
        assumeTrue(PlatformDependent.isJfrEnabled(), "JFR is not available");
    }

    /** What a hook does when it is run: once. */
    private static Runnable once(final Runnable action) {
        final AtomicBoolean done = new AtomicBoolean();
        return new Runnable() {
            @Override
            public void run() {
                if (done.compareAndSet(false, true)) {
                    action.run();
                }
            }
        };
    }

    private static void unchecked(TestThreads.Body body, JfrEvents jfr, boolean fastThreadLocal) {
        try {
            jfr.runOnThread(fastThreadLocal, body);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A buffer of the same size allocated while a released one is being purged takes other memory, keeps its bytes
     * when the release is over, and is the only memory in use then.
     */
    @Test
    void anAllocationRacingTheReleaseOfALargeBufferKeepsItsBytes() throws Exception {
        final AdaptiveByteBufAllocator alloc = allocator(Geometry.TWO_MIB_SEGMENTS);
        final int size = Geometry.TWO_MIB_SEGMENTS.direct.regionSize;
        ByteBuf released = alloc.directBuffer(size);
        long address = released.memoryAddress();
        final AtomicReference<ByteBuf> racing = new AtomicReference<ByteBuf>();
        source.get().onPurge(once(() -> {
            try {
                TestThreads.runOnThread(false, () -> {
                    ByteBuf buf = alloc.directBuffer(size);
                    racing.set(buf);
                    stamp(buf, 7, 0, 4096);
                    buf.setLong(size - 8, 7);
                });
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }));
        released.release();
        source.get().onPurge(null);
        ByteBuf racer = racing.get();
        assertNotNull(racer, "the release purged nothing");
        verify(racer, 7, 4096);
        assertEquals(7, racer.getLong(size - 8));
        assertFalse(overlaps(address, size, racer.memoryAddress(), size), "the racing buffer is in the purged range");
        assertEquals(size, alloc.usedDirectMemory());
        // Released only once the assertions passed: after a failure its release would be accounted a second time and
        // hide the failure.
        racer.release();
    }

    /**
     * A release whose purge fails does not throw; the memory stays counted, the same buffer again is not charged a
     * second time and keeps its bytes, and the Purge event of the release says it failed.
     */
    @Test
    void aFailedPurgeAtReleaseIsNotThrownAndKeepsTheMemoryCounted() throws Exception {
        assumeJfr();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            AdaptiveByteBufAllocator alloc = allocator(Geometry.TWO_MIB_SEGMENTS);
            int size = Geometry.TWO_MIB_SEGMENTS.direct.regionSize;
            ByteBuf buf = alloc.directBuffer(size);
            long address = buf.memoryAddress();
            source.get().failNextPurge();
            buf.release();
            assertEquals(size, alloc.usedDirectMemory(), "memory that was not given back is still in use");
            ByteBuf again = alloc.directBuffer(size);
            try {
                assertEquals(size, alloc.usedDirectMemory(), "charged twice");
                stamp(again, 3, 0, 4096);
                verify(again, 3, 4096);
            } finally {
                again.release();
            }
            assertEquals(0, alloc.usedDirectMemory());
            jfr.stop();
            List<RecordedEvent> purges = jfr.events(PageStorePurgeEvent.NAME);
            assertEquals(2, purges.size());
            assertTrue(purges.get(0).getBoolean("failed"));
            assertEquals(address, purges.get(0).getLong("address"));
            assertEquals(size, purges.get(0).getLong("length"));
            assertFalse(purges.get(1).getBoolean("failed"));
        }
    }

    /**
     * An allocation of a thread with a heap of its own, made while the purger is inside a purge call, neither waits for
     * the purge nor takes a range it purges: the buffers are outside every range purged in the pass, keep their bytes
     * when the pass is over, and cost at most one region.
     */
    @Test
    void anAllocationRacingAPurgeNeitherWaitsNorTakesThePurgedRange() throws Exception {
        assumeJfr();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = allocator(Geometry.DEFAULTS);
            final int segment = Geometry.DEFAULTS.direct.segmentSize;
            final List<ByteBuf> segments = new ArrayList<ByteBuf>();
            jfr.runOnThread(false, () -> segments.addAll(wholeSegments(alloc, segment, 4)));
            ByteBuf kept = segments.remove(0);
            releaseAll(segments);

            final List<ByteBuf> racing = new ArrayList<ByteBuf>();
            final List<Thread> racers = new ArrayList<Thread>();
            source.get().onPurge(once(() -> unchecked(() -> {
                for (int i = 0; i < 200; i++) {
                    final ByteBuf buf = alloc.directBuffer(1024);
                    stamp(buf, 100 + i);
                    racing.add(buf);
                }
                final ByteBuf big = alloc.directBuffer(segment);
                stamp(big, 1000);
                racing.add(big);
            }, jfr, true)));
            jfr.runOnThread(false, () -> useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true)));
            source.get().onPurge(null);
            try {
                for (int i = 0; i < 200; i++) {
                    verify(racing.get(i), 100 + i);
                }
                verify(racing.get(200), 1000);
                jfr.stop();

                List<RecordedEvent> purges = jfr.events(PageStorePurgeEvent.NAME);
                assertFalse(purges.isEmpty());
                for (RecordedEvent purge : purges) {
                    for (ByteBuf buf : racing) {
                        assertFalse(overlaps(purge.getLong("address"), purge.getLong("length"), buf.memoryAddress(),
                                slotLength(buf)), "a purge covers a buffer allocated meanwhile");
                    }
                    assertFalse(overlaps(purge.getLong("address"), purge.getLong("length"), kept.memoryAddress(),
                            slotLength(kept)));
                }
                assertDisjoint(concat(racing, kept));
                assertTrue(jfr.events(PageStoreMapEvent.NAME).size() <= 2, "at most a region for the racing thread");
            } finally {
                releaseAll(racing);
                kept.release();
            }
        }
    }

    private static List<ByteBuf> concat(List<ByteBuf> buffers, ByteBuf more) {
        List<ByteBuf> all = new ArrayList<ByteBuf>(buffers);
        all.add(more);
        return all;
    }

    /**
     * A buffer released while a purge pass is running, in a segment the pass already went by, is purged later: the
     * clock moves and a thread allocates until the allocator gives nothing more back, and the Purge events cover the
     * segment, once, none failed. Which call purges it is the allocator's policy.
     */
    @Test
    void aReleaseDuringAPurgePassIsPurgedLater() throws Exception {
        assumeJfr();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = allocator(Geometry.DEFAULTS);
            final int segment = Geometry.DEFAULTS.direct.segmentSize;
            final List<ByteBuf> segments = new ArrayList<ByteBuf>();
            jfr.runOnThread(false, () -> segments.addAll(wholeSegments(alloc, segment, 4)));
            // The first segment is held while the first pass goes by, and released from inside its first purge call.
            final ByteBuf held = segments.remove(0);
            final long address = held.memoryAddress();
            releaseAll(segments);
            source.get().onPurge(once(held::release));
            jfr.runOnThread(false, () -> useUntilQuiet(alloc, ticker, pooledBuffers(alloc, true)));
            source.get().onPurge(null);
            jfr.stop();

            long covered = 0;
            for (RecordedEvent purge : jfr.events(PageStorePurgeEvent.NAME)) {
                assertFalse(purge.getBoolean("failed"));
                if (overlaps(purge.getLong("address"), purge.getLong("length"), address, segment)) {
                    covered += Math.min(purge.getLong("address") + purge.getLong("length"), address + segment)
                            - Math.max(purge.getLong("address"), address);
                }
            }
            assertEquals(segment, covered, "the buffer released during a pass was not purged, once, by the next ones");
        }
    }

    /**
     * An allocation that does not need a region goes on while another thread is adding one, holding the store's lock:
     * the buffers do not overlap, keep their bytes, the racing thread maps nothing, and the regions are the two that
     * were added.
     */
    @Test
    void allocationsProceedWhileARegionIsBeingAdded() throws Exception {
        assumeJfr();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = allocator(Geometry.SMALL_REGIONS);
            final int segment = Geometry.SMALL_REGIONS.direct.segmentSize;
            final List<ByteBuf> live = new ArrayList<ByteBuf>();
            final List<ByteBuf> meanwhile = new ArrayList<ByteBuf>();
            final List<Long> seeds = new ArrayList<Long>();
            // The first region holds two segments: one is taken, one is free for the thread that races.
            jfr.runOnThread(false, () -> {
                final ByteBuf first = alloc.directBuffer(segment);
                stamp(first, 1);
                live.add(first);
            });
            final AtomicReference<Thread> racer = new AtomicReference<Thread>();
            source.get().onMap(once(() -> {
                try {
                    racer.set(jfr.runOnThread(false, () -> {
                        for (int i = 0; i < 50; i++) {
                            final ByteBuf buf = alloc.directBuffer(1024);
                            stamp(buf, 10 + i);
                            meanwhile.add(buf);
                            seeds.add(10L + i);
                        }
                        for (int i = 0; i < 50; i += 2) {
                            verify(meanwhile.get(i), seeds.get(i));
                            meanwhile.get(i).release();
                        }
                    }));
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }));
            // A run of two segments does not fit the one that is free: a second region.
            jfr.runOnThread(false, () -> {
                final ByteBuf run = alloc.directBuffer(2 * segment);
                stamp(run, 2);
                live.add(run);
            });
            source.get().onMap(null);
            List<ByteBuf> kept = new ArrayList<ByteBuf>();
            try {
                for (int i = 1; i < 50; i += 2) {
                    kept.add(meanwhile.get(i));
                }
                live.addAll(kept);
                assertDisjoint(live);
                verify(live.get(0), 1);
                verify(live.get(1), 2);
                for (int i = 0; i < kept.size(); i++) {
                    verify(kept.get(i), seeds.get(2 * i + 1));
                }
                jfr.stop();
                assertEquals(0, jfr.eventsOf(PageStoreMapEvent.NAME, racer.get()).size());
                assertEquals(2, jfr.events(PageStoreMapEvent.NAME).size(), "the regions mapped");
            } finally {
                releaseAll(live);
            }
        }
    }

    /**
     * Two threads with heaps of their own find no room in the only region: the first maps a second one, the second,
     * which waits for it, uses that region and maps none. One region is mapped, and the buffers keep their bytes and
     * share no memory.
     */
    @Test
    void aThreadThatWaitedForARegionUsesTheOneMapped() throws Exception {
        assumeJfr();
        assumeThreadLocalHeaps();
        try (JfrEvents jfr = new JfrEvents(dir, false)) {
            final AdaptiveByteBufAllocator alloc = allocator(Geometry.SMALL_REGIONS);
            final int segment = Geometry.SMALL_REGIONS.direct.segmentSize;
            final List<ByteBuf> live = new ArrayList<ByteBuf>();
            // The first region holds two segments, and both are taken.
            jfr.runOnThread(true, () -> {
                for (int i = 0; i < 2; i++) {
                    final ByteBuf buf = alloc.directBuffer(segment);
                    stamp(buf, 1 + i);
                    live.add(buf);
                }
            });
            final AtomicReference<TestThreads.Started> second = new AtomicReference<TestThreads.Started>();
            final AtomicReference<ByteBuf> other = new AtomicReference<ByteBuf>();
            source.get().onMap(once(() -> {
                // This thread holds the store's lock, inside the mapping of the second region. The other thread finds
                // no room too, and parks on the lock until this one is done.
                second.set(jfr.start(true, () -> {
                    final ByteBuf buf = alloc.directBuffer(segment);
                    stamp(buf, 4);
                    other.set(buf);
                }));
                final Thread thread = second.get().thread();
                // The one wait of this test, on a state and not on time: the thread is parked by the store, on its
                // lock, or is over. Parked elsewhere (the executor's queue, say) is not that.
                while (!parkedByTheStore(thread) && thread.getState() != Thread.State.TERMINATED) {
                    Thread.yield();
                }
            }));
            Thread first = jfr.runOnThread(true, () -> {
                final ByteBuf buf = alloc.directBuffer(segment);
                stamp(buf, 3);
                live.add(buf);
            });
            source.get().onMap(null);
            second.get().join();
            live.add(other.get());
            try {
                jfr.stop();
                assertEquals(1, jfr.eventsOf(PageStoreMapEvent.NAME, first).size(), "the region the first mapped");
                assertEquals(0, jfr.eventsOf(PageStoreMapEvent.NAME, second.get().thread()).size(),
                        "the second thread mapped a region of its own");
                assertEquals(2, jfr.events(PageStoreMapEvent.NAME).size(), "the regions mapped");
                assertEquals(4L * segment, alloc.usedDirectMemory());
                assertDisjoint(live);
                verify(live.get(0), 1);
                verify(live.get(1), 2);
                verify(live.get(2), 3);
                verify(live.get(3), 4);
            } finally {
                releaseAll(live);
            }
        }
    }

    /** Releases to a stripe busy mapping a region are all served next, from chunks only their notes can bring back. */
    @Test
    void aReleaseToABusyStripeIsAppliedLater() throws Exception {
        final AdaptiveByteBufAllocator alloc = allocator(Geometry.SMALL_REGIONS);
        final int beyondTheProbe = 2;
        runOnThread(false, () -> {
            // the oldest chunks, then as many full chunks as an allocation probes for a free slot, newest first
            List<ByteBuf> live = stamped(alloc, Memory.DIRECT_MAPPED,
                    (SizeClassMagazine.MAX_FULL_PROBE + beyondTheProbe) * SLOTS);
            List<ByteBuf> released = new ArrayList<ByteBuf>();
            Set<Long> addresses = new HashSet<Long>();
            for (int chunk = beyondTheProbe - 1; chunk >= 0; chunk--) {
                ByteBuf buf = live.remove(chunk * SLOTS);
                released.add(buf);
                addresses.add(buf.memoryAddress());
            }
            List<ByteBuf> segments =
                    wholeSegmentsUntilAMapping(alloc, Geometry.SMALL_REGIONS.direct, () -> releaseAll(released));
            long used = alloc.usedDirectMemory();
            List<ByteBuf> next = stamped(alloc, Memory.DIRECT_MAPPED, beyondTheProbe);
            live.addAll(next);
            Set<Long> reused = new HashSet<Long>();
            for (ByteBuf buf : next) {
                reused.add(buf.memoryAddress());
            }
            assertEquals(addresses, reused, "the slots released to the busy stripe were not reused");
            assertEquals(used, alloc.usedDirectMemory(), "the allocations took memory");
            verifyStamped(live);
            releaseAll(live);
            releaseAll(segments);
        });
    }

    /** A note drained after its chunk gave its span back is harmless: an owner heap leaves one per remote release. */
    @ParameterizedTest
    @EnumSource(value = Memory.class, names = {"DIRECT_MALLOC", "HEAP"})
    void aNoteDrainedAfterItsChunkGaveItsSpanBackIsHarmless(final Memory memory) throws Exception {
        assumeThreadLocalHeaps();
        final AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, memory);
        final int slots = new SizeClassTable(memory.config()).slots[SizeClassTable.sizeClassIndex(SIZE)];
        runOnThread(true, () -> {
            fillKeptEmptyBytes(alloc, memory);
            List<ByteBuf> first = stamped(alloc, memory, slots);
            List<ByteBuf> live = stamped(alloc, memory, 1);
            ByteBuf slot = first.get(0);
            Object where = memory.direct ? slot.memoryAddress() : Arrays.asList(slot.array(), slot.arrayOffset());
            ByteBuf released = first.remove(slots - 1);
            runOnThread(false, released::release);
            // the first chunk empties with its note queued and no kept bytes left; notes drain before a span is claimed
            releaseAll(first);
            live.addAll(stamped(alloc, memory, slots - 1));
            long used = alloc.usedDirectMemory() + alloc.usedHeapMemory();
            List<ByteBuf> next = stamped(alloc, memory, slots);
            ByteBuf reused = next.get(0);
            assertEquals(where, memory.direct ? reused.memoryAddress()
                    : Arrays.asList(reused.array(), reused.arrayOffset()),
                    "the empty chunk was kept, or its span went elsewhere");
            assertEquals(used, alloc.usedDirectMemory() + alloc.usedHeapMemory(), "the next chunk took memory");
            live.addAll(next);
            verifyStamped(live);
            releaseAll(live);
        });
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory() + alloc.usedHeapMemory(), "the close returns everything");
    }

    /** As above on a stripe: the release finds its lock held by the allocation that maps a region. */
    @Test
    void aNoteDrainedOnAStripeAfterItsChunkGaveItsSpanBackIsHarmless() throws Exception {
        final AdaptiveByteBufAllocator alloc = allocator(Geometry.SMALL_REGIONS);
        runOnThread(false, () -> {
            fillKeptEmptyBytes(alloc, Memory.DIRECT_MAPPED);
            List<ByteBuf> first = stamped(alloc, Memory.DIRECT_MAPPED, SLOTS);
            List<ByteBuf> live = stamped(alloc, Memory.DIRECT_MAPPED, 1);
            long address = first.get(0).memoryAddress();
            ByteBuf released = first.remove(SLOTS - 1);
            List<ByteBuf> segments =
                    wholeSegmentsUntilAMapping(alloc, Geometry.SMALL_REGIONS.direct, released::release);
            releaseAll(first);
            live.addAll(stamped(alloc, Memory.DIRECT_MAPPED, SLOTS - 1));
            long used = alloc.usedDirectMemory();
            List<ByteBuf> next = stamped(alloc, Memory.DIRECT_MAPPED, SLOTS);
            assertEquals(address, next.get(0).memoryAddress(), "the empty chunk was kept, or its span went elsewhere");
            assertEquals(used, alloc.usedDirectMemory(), "the next chunk took memory");
            live.addAll(next);
            verifyStamped(live);
            releaseAll(live);
            releaseAll(segments);
        });
        alloc.close();
        assertEquals(0, alloc.usedDirectMemory(), "the close returns everything");
    }

    /** {@code count} buffers of {@link #SIZE}, each stamped with the pattern of its address or array offset. */
    private static List<ByteBuf> stamped(AdaptiveByteBufAllocator alloc, Memory memory, int count) {
        List<ByteBuf> buffers = new ArrayList<ByteBuf>();
        for (int i = 0; i < count; i++) {
            ByteBuf buf = memory.direct ? alloc.directBuffer(SIZE) : alloc.heapBuffer(SIZE);
            buffers.add(buf);
            stamp(buf, buf.hasArray() ? buf.arrayOffset() : buf.memoryAddress());
        }
        return buffers;
    }

    private static void verifyStamped(List<ByteBuf> buffers) {
        assertDisjoint(buffers);
        for (ByteBuf buf : buffers) {
            verify(buf, buf.hasArray() ? buf.arrayOffset() : buf.memoryAddress());
        }
    }

    /**
     * Whole segments, kept, until one maps a region: inside that mapping another thread runs {@code remote}, while
     * the allocating thread holds the store's lock and, on a stripe, the stripe's.
     */
    private List<ByteBuf> wholeSegmentsUntilAMapping(AdaptiveByteBufAllocator alloc, PageStoreConfig config,
            final TestThreads.Body remote) {
        final AtomicBoolean done = new AtomicBoolean();
        source.get().onMap(once(() -> {
            try {
                runOnThread(false, remote);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            done.set(true);
        }));
        List<ByteBuf> segments = new ArrayList<ByteBuf>();
        for (int i = 0; !done.get(); i++) {
            assertTrue(i <= config.segmentsPerRegion(), "no region was mapped");
            segments.add(alloc.directBuffer(config.segmentSize));
        }
        source.get().onMap(null);
        return segments;
    }

    /** Whether {@code thread} waits, and the first frame of its stack that is not the JDK's is the store's. */
    private static boolean parkedByTheStore(Thread thread) {
        if (thread.getState() != Thread.State.WAITING) {
            return false;
        }
        for (StackTraceElement frame : thread.getStackTrace()) {
            String name = frame.getClassName();
            if (!name.startsWith("java.") && !name.startsWith("jdk.") && !name.startsWith("sun.")) {
                return name.equals(PageStore.class.getName());
            }
        }
        return false;
    }

    /** A span freed by another thread while the purger holds the first slices of a free group stays findable. */
    @Test
    void aSpanFreedDuringAPurgeIsServedBeforeAnEmptySegment() throws Exception {
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        int slice = config.sliceSize;
        int perSegment = config.slicesPerSegment();
        int group = 8;
        assumePooled(3 * slice);
        AdaptiveByteBufAllocator alloc = allocator(Geometry.DEFAULTS);
        List<ByteBuf> held = new ArrayList<ByteBuf>();
        ByteBuf first = null;
        ByteBuf rest = null;
        ByteBuf freed = null;
        final AtomicBoolean freedInPass = new AtomicBoolean();
        try {
            first = alloc.directBuffer(3 * slice);
            rest = alloc.directBuffer((group - 3) * slice);
            freed = alloc.directBuffer(3 * slice);
            final ByteBuf toFree = freed;
            held.add(alloc.directBuffer((group - 3) * slice));
            long start = first.memoryAddress();
            // A span of a group's length starts at a multiple of it, any other span anywhere.
            held.add(alloc.directBuffer(3 * slice));
            ByteBuf probe = alloc.directBuffer(group * slice);
            held.add(probe);
            assertEquals(start + 3L * group * slice, probe.memoryAddress(), "a group is not " + group + " slices");
            held.add(alloc.directBuffer((group - 3) * slice));
            for (int s = 4 * group; s < perSegment; s += group) {
                held.add(alloc.directBuffer(group * slice));
            }
            long freedAddress = freed.memoryAddress();
            assertEquals(start + 3L * slice, rest.memoryAddress(), "the first group is the first two spans");
            assertEquals(start + (long) group * slice, freedAddress, "the third span starts the second group");
            assertEquals(start + (long) (perSegment - group) * slice, held.get(held.size() - 1).memoryAddress(),
                    "the spans fill one segment");
            long full = (long) perSegment * slice;
            assertEquals(full, alloc.usedDirectMemory());

            // Only the first span waits the purge delay: the pass holds its slices alone, and the group is free.
            first.release();
            first = null;
            ticker.advance(2, TimeUnit.HOURS);
            rest.release();
            rest = null;
            source.get().onPurge(once(() -> {
                try {
                    runOnThread(false, () -> {
                        toFree.release();
                        freedInPass.set(true);
                    });
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }));
            // A whole segment runs the pass and takes an empty segment.
            held.add(alloc.directBuffer(config.segmentSize));
            source.get().onPurge(null);
            assertTrue(freedInPass.get(), "the hook did not run during the pass");
            assertEquals(2 * full - 3L * slice, alloc.usedDirectMemory(), "the pass purged the first span, no more");

            // The next pass purges every free slice left, as one run: rest and freed are adjacent.
            ticker.advance(2, TimeUnit.HOURS);
            ByteBuf group2 = alloc.directBuffer(group * slice);
            held.add(group2);
            assertEquals(start, group2.memoryAddress(), "the group is taken again");
            assertEquals(2 * full - 3L * slice, alloc.usedDirectMemory(),
                    "the second pass purged the free slices that had memory");

            ByteBuf served = alloc.directBuffer(3 * slice);
            held.add(served);
            assertEquals(freedAddress, served.memoryAddress(),
                    "a span took an empty segment while free slices of a segment in use fit it");
        } finally {
            releaseAll(held);
            // A released buffer's object is pooled: it is not asked for its count.
            for (ByteBuf buf : new ByteBuf[] {first, rest, freedInPass.get() ? null : freed}) {
                if (buf != null) {
                    buf.release();
                }
            }
        }
    }

    /**
     * Slices freed again while the purger holds an older free run of their segment are not purged with it: the pass
     * gives them back free and committed, purges the rest, and the next span of their length takes them uncharged.
     */
    @Test
    void slicesFreedAgainDuringAPassStayCommittedAndAreTakenFirst() throws Exception {
        assumeThreadLocalHeaps();
        final AdaptiveByteBufAllocator alloc = allocator(Geometry.TWO_SEGMENTS_OF_64_SLICES);
        final PageStoreConfig config = Geometry.TWO_SEGMENTS_OF_64_SLICES.direct;
        final int segment = config.segmentSize;
        final int spanSlices = 8;
        final int span = spanSlices * config.sliceSize;
        final int young = 2;
        final int run = 3;
        final AtomicLong youngAddress = new AtomicLong(-1);
        runOnThread(true, () -> {
            List<ByteBuf> spans = new ArrayList<ByteBuf>();
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            try {
                for (int i = 0; i < config.slicesPerSegment() / spanSlices; i++) {
                    spans.add(alloc.directBuffer(span));
                }
                long base = spans.get(0).memoryAddress();
                for (int i = 0; i < spans.size(); i++) {
                    assertEquals(base + (long) i * span, spans.get(i).memoryAddress(), "span " + i);
                }
                assertEquals(segment, alloc.usedDirectMemory());
                List<ByteBuf> freed = new ArrayList<ByteBuf>();
                for (int i = 0; i < spans.size(); i++) {
                    (i == 0 || i >= young && i < young + run ? freed : held).add(spans.get(i));
                }
                spans.clear();
                releaseAll(freed);
                ticker.advance(2 * config.purgeDelayNanos, TimeUnit.NANOSECONDS);
                source.get().onPurge(once(() -> {
                    try {
                        runOnThread(true, () -> {
                            ByteBuf again = alloc.directBuffer(span);
                            youngAddress.set(again.memoryAddress());
                            again.release();
                        });
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                }));
                ByteBuf whole = alloc.directBuffer(segment);
                held.add(whole);
                source.get().onPurge(null);

                long youngStart = base + (long) young * span;
                assertEquals(youngStart, youngAddress.get(), "the span taken in the first purge call");
                assertEquals(base + segment, whole.memoryAddress(), "the whole segment is the region's second");
                for (long[] call : source.get().purgeCalls()) {
                    assertFalse(overlaps(call[0], call[1], youngStart, span), "a purge call covers the young span");
                }
                assertArrayEquals(new long[][] {{base, span}, {youngStart + span, (run - 1L) * span}},
                        source.get().purged(), "the idle slices purged");
                long used = 2L * segment - span - (run - 1L) * span;
                assertEquals(used, alloc.usedDirectMemory());
                ByteBuf reused = alloc.directBuffer(span);
                held.add(reused);
                assertEquals(youngStart, reused.memoryAddress(), "the young span was not taken first");
                assertEquals(used, alloc.usedDirectMemory(), "the young span was charged again");
            } finally {
                releaseAll(spans);
                releaseAll(held);
            }
        });
    }

    /** An Error from a purge call reaches the allocation that ran the pass, and the pass frees every slice it held. */
    @Test
    void anErrorInAPurgeCallFreesEverySliceThePassHeld() throws Exception {
        final PageStoreConfig config = Geometry.TWO_SEGMENTS_OF_64_SLICES.direct;
        final int slice = config.sliceSize;
        final int segment = config.segmentSize;
        assumePooled(3 * slice);
        final AdaptiveByteBufAllocator alloc = allocator(Geometry.TWO_SEGMENTS_OF_64_SLICES);
        final Error sentinel = new Error("purge failed on purpose");
        final AtomicInteger calls = new AtomicInteger();
        final AtomicReference<ByteBuf> taken = new AtomicReference<ByteBuf>();
        runOnThread(true, () -> {
            List<ByteBuf> held = new ArrayList<ByteBuf>();
            try {
                ByteBuf first = alloc.directBuffer(8 * slice);
                ByteBuf second = alloc.directBuffer(8 * slice);
                ByteBuf third = alloc.directBuffer(20 * slice);
                ByteBuf fourth = alloc.directBuffer(3 * slice);
                held.add(second);
                held.add(fourth);
                long base = first.memoryAddress();
                assertEquals(base + 8L * slice, second.memoryAddress(), "second span");
                assertEquals(base + 16L * slice, third.memoryAddress(), "third span");
                assertEquals(base + 36L * slice, fourth.memoryAddress(), "fourth span");
                assertEquals(39L * slice, alloc.usedDirectMemory());
                stamp(second, 1);
                stamp(fourth, 2);
                first.release();
                third.release();
                ticker.advance(2 * config.purgeDelayNanos, TimeUnit.NANOSECONDS);
                source.get().onPurge(() -> {
                    int call = calls.incrementAndGet();
                    if (call == 1) {
                        try {
                            runOnThread(true, () -> {
                                ByteBuf buf = alloc.directBuffer(3 * slice);
                                stamp(buf, 3);
                                taken.set(buf);
                            });
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    } else if (call == 2) {
                        source.get().failNextPurge(sentinel);
                    }
                });
                Error thrown;
                try {
                    thrown = assertThrows(Error.class, () -> alloc.directBuffer(segment));
                } finally {
                    source.get().onPurge(null);
                    if (taken.get() != null) {
                        held.add(taken.get());
                    }
                }
                assertSame(sentinel, thrown);
                assertEquals(base + 32L * slice, taken.get().memoryAddress(), "the span taken in the first purge call");
                assertArrayEquals(new long[][] {{base, 8L * slice}, {base + 16L * slice, 16L * slice}},
                        source.get().purgeCalls(), "the purge calls of the failed pass");
                assertArrayEquals(new long[][] {{base, 8L * slice}}, source.get().purged(), "the slices purged");
                assertEquals(31L * slice, alloc.usedDirectMemory(), "a failed purge was credited");
                verify(second, 1);
                verify(fourth, 2);
                verify(taken.get(), 3);
                releaseAll(held);
                held.clear();
                ticker.advance(2 * config.purgeDelayNanos, TimeUnit.NANOSECONDS);
                ByteBuf whole = alloc.directBuffer(segment);
                held.add(whole);
                assertEquals(base, whole.memoryAddress(), "the whole segment is not the first one, free again");
                assertEquals(segment, alloc.usedDirectMemory());
                assertArrayEquals(new long[][] {{base, 8L * slice}, {base + 8L * slice, 31L * slice}},
                        source.get().purged(), "the slices purged");
            } finally {
                releaseAll(held);
            }
        });
    }

    /**
     * An Error from purging a run of whole segments as it is released reaches the caller, and the run is still freed.
     * The buffer grows out of the run to release it: a release() that throws would leave its leak record open.
     */
    @Test
    void anErrorPurgingAReleasedRunFreesItsSegments() {
        AdaptiveByteBufAllocator alloc = allocator(Geometry.EIGHT_SEGMENTS_OF_64_SLICES);
        int run = Geometry.EIGHT_SEGMENTS_OF_64_SLICES.direct.regionSize;
        Error sentinel = new Error("purge failed on purpose");
        ByteBuf buf = alloc.directBuffer(run);
        long base = buf.memoryAddress();
        stamp(buf, 4, 0, 4096);
        source.get().failNextPurge(sentinel);
        try {
            assertSame(sentinel, assertThrows(Error.class, () -> buf.capacity(run + 1)));
            verify(buf, 4, 4096);
        } finally {
            buf.release();
        }
        assertArrayEquals(new long[][] {{base, run}}, source.get().purgeCalls(), "the release purged the run");
        assertEquals(0, source.get().purged().length);
        assertEquals(run, alloc.usedDirectMemory(), "a failed purge was credited");
        ByteBuf again = alloc.directBuffer(run);
        try {
            assertEquals(base, again.memoryAddress(), "the run is not taken again in place");
            assertEquals(run, alloc.usedDirectMemory(), "charged twice");
        } finally {
            again.release();
        }
        assertEquals(0, alloc.usedDirectMemory());
    }
}
