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

import io.netty.buffer.AbstractByteBuf;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.concurrent.FastThreadLocalThread;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.blockhound.BlockHound;
import reactor.blockhound.BlockingOperationError;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Each test runs an operation on a {@link FastThreadLocalThread}, which BlockHound treats as non-blocking, and has it
 * wait inside a method the integration allows: in a gated callback of the injected region or memory source, or on a
 * lock that another thread holds while it waits in one. The gate opens once the operation is seen waiting there.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class PageStoreBlockHoundTest {
    private static final int SEGMENT_SIZE = 4 * 1024 * 1024;
    /** Mapped regions of two segments; without a region source, regions of one segment from the memory source. */
    private static final PageStoreConfig CONFIG = new PageStoreConfig(SEGMENT_SIZE, PageStoreConfig.SLICE_SIZE_BYTES,
            AdaptivePoolingAllocator.Heap.DECAY_INTERVAL_NANOS, 2 * SEGMENT_SIZE,
            PageStoreConfig.REGION_ALIGNMENT_BYTES, SEGMENT_SIZE);

    private final MockTicker ticker = Ticker.newMockTicker();

    @BeforeAll
    static void installBlockHound() {
        BlockHound.install();
    }

    @Test
    void mappingARegionMayBlock() throws Exception {
        GatedRegionSource source = new GatedRegionSource();
        AdaptiveByteBufAllocator alloc = mappedAllocator(source);
        Semaphore gate = new Semaphore(0);
        source.beforeMap.set(gate::acquireUninterruptibly);
        try {
            runParkedIn("PageStore", "addRegion", gate, () -> {
                alloc.directBuffer(32).release();
                return null;
            });
        } finally {
            alloc.close();
        }
        assertEquals(1, source.mapped.size());
        assertEquals(source.mapped, source.unmapped);
        assertEquals(0, alloc.usedDirectMemory());
    }

    @Test
    void closeMayBlockUnmappingARegion() throws Exception {
        GatedRegionSource source = new GatedRegionSource();
        AdaptiveByteBufAllocator alloc = mappedAllocator(source);
        alloc.directBuffer(32).release();
        Semaphore gate = new Semaphore(0);
        source.beforeUnmap.set(gate::acquireUninterruptibly);
        try {
            runParkedIn("PageStore", "close", gate, () -> {
                alloc.close();
                return null;
            });
        } finally {
            alloc.close();
        }
        assertEquals(1, source.mapped.size());
        assertEquals(source.mapped, source.unmapped);
        assertEquals(0, alloc.usedDirectMemory());
    }

    @Test
    void releasingAnIdleRegionMayBlockOnTheStoreLock() throws Exception {
        assumeFalse(AdaptivePoolingAllocator.IS_LOW_MEM, "in low-memory mode no region serves a buffer of a segment");
        AtomicReference<Runnable> beforeAllocate = new AtomicReference<Runnable>();
        AdaptivePoolingAllocator allocator = mallocAllocator(beforeAllocate);
        ByteBuf whole = allocator.allocate(SEGMENT_SIZE, SEGMENT_SIZE);
        Semaphore gate = new Semaphore(0);
        beforeAllocate.set(gate::acquireUninterruptibly);
        FutureTask<Void> mapping = new FutureTask<Void>(() -> {
            allocator.allocate(SEGMENT_SIZE, SEGMENT_SIZE).release();
            return null;
        });
        Thread holder = new Thread(mapping);
        holder.start();
        try {
            awaitParkedIn(holder, mapping, "PageStore", "addRegion");
            whole.release();
            ticker.advance(2 * CONFIG.purgeDelayNanos, TimeUnit.NANOSECONDS);
            // no region holds a run of segments: the allocation runs the due purge and has claimed nothing
            runParkedIn("PageStore", "releaseIdleRegion", gate, () -> {
                allocator.allocate(2 * SEGMENT_SIZE, 2 * SEGMENT_SIZE).release();
                return null;
            });
            mapping.get();
            assertEquals(SEGMENT_SIZE, allocator.usedMemory(), "the idle region went back, the new one stays");
        } finally {
            gate.release();
            holder.join();
            allocator.close();
        }
        assertEquals(0, allocator.usedMemory());
    }

    @Test
    void closingAStripedHeapMayBlockOnItsLock() throws Exception {
        AtomicReference<Runnable> beforeAllocate = new AtomicReference<Runnable>();
        AdaptivePoolingAllocator allocator = mallocAllocator(beforeAllocate);
        Semaphore gate = new Semaphore(0);
        IllegalStateException refused = new IllegalStateException("refused on purpose");
        beforeAllocate.set(() -> {
            gate.acquireUninterruptibly();
            throw refused;
        });
        // a thread without a heap of its own maps under its stripe's lock, and gets no buffer to outlive the close
        FutureTask<ByteBuf> mapping = new FutureTask<ByteBuf>(() -> allocator.allocate(32, 32));
        Thread holder = new Thread(mapping);
        holder.start();
        try {
            awaitParkedIn(holder, mapping, "PageStore", "addRegion");
            runParkedIn("AdaptivePoolingAllocator$Heap", "close", gate, () -> {
                allocator.close();
                return null;
            });
            ExecutionException e = assertThrows(ExecutionException.class, mapping::get);
            assertSame(refused, e.getCause());
        } finally {
            gate.release();
            holder.join();
            allocator.close();
        }
        assertEquals(0, allocator.usedMemory());
    }

    /** BlockHound reports a contended lock that no integration allows: the tests above would prove nothing else. */
    @Test
    void aContendedLockOutsideTheAllowListIsReported() throws Exception {
        ReentrantLock lock = new ReentrantLock();
        lock.lock();
        FutureTask<Void> task = new FutureTask<>(() -> {
            lock.lock();
            lock.unlock();
            return null;
        });
        try {
            Thread thread = new FastThreadLocalThread(task);
            thread.start();
            ExecutionException e = assertThrows(ExecutionException.class, () -> task.get());
            assertInstanceOf(BlockingOperationError.class, e.getCause());
            thread.join();
        } finally {
            lock.unlock();
        }
    }

    private AdaptiveByteBufAllocator mappedAllocator(GatedRegionSource source) {
        assumeTrue(MmapRegionSource.isAvailable(), "mmap(2) regions are not linked in this execution");
        return new AdaptiveByteBufAllocator(true, true, CONFIG, PageStoreConfig.heapDefaults(), a -> source, ticker);
    }

    private AdaptivePoolingAllocator mallocAllocator(AtomicReference<Runnable> beforeAllocate) {
        return new AdaptivePoolingAllocator((initialCapacity, maxCapacity) -> {
            runOnce(beforeAllocate);
            return Roots.direct(UnpooledByteBufAllocator.DEFAULT, initialCapacity, maxCapacity);
        }, false, null, CONFIG, ticker);
    }

    private static void runOnce(AtomicReference<Runnable> hook) {
        Runnable run = hook.getAndSet(null);
        if (run != null) {
            run.run();
        }
    }

    /** Runs the operation on a non-blocking thread, opens {@code gate} once it waits inside {@code type.method}. */
    private static void runParkedIn(String type, String method, Semaphore gate, Callable<Void> operation)
            throws Exception {
        FutureTask<Void> task = new FutureTask<Void>(operation);
        Thread runner = new FastThreadLocalThread(task);
        runner.start();
        InterruptedException timedOut = null;
        try {
            awaitParkedIn(runner, task, type, method);
        } catch (InterruptedException e) {
            timedOut = e;
        } finally {
            gate.release();
            runner.join();
        }
        task.get(); // also after the timeout: the operation's own failure, e.g. a BlockingOperationError, is the cause
        if (timedOut != null) {
            throw timedOut;
        }
    }

    private static void awaitParkedIn(Thread thread, FutureTask<?> task, String type, String method)
            throws Exception {
        // Bounded by the class's @Timeout only: the thread parks inside type.method, or ends (a BlockingOperationError,
        // or an operation that never waited). The timeout interrupts this thread, so the poll must check for it.
        boolean parked = false;
        while (!parked && !task.isDone()) {
            parked = parkedIn(thread, type, method);
            if (!parked) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                Thread.yield();
            }
        }
        if (!parked) {
            task.get(); // rethrows a BlockingOperationError; else the operation never waited
        }
        assertTrue(parked, "the operation must wait inside " + type + "." + method);
    }

    private static boolean parkedIn(Thread thread, String type, String method) {
        if (thread.getState() != Thread.State.WAITING) {
            return false;
        }
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().equals("io.netty.incubator.allocator." + type)
                    && frame.getMethodName().equals(method)) {
                return true;
            }
        }
        return false;
    }

    /** A real {@link MmapRegionSource}; its next mapping, and its next unmapping, first run the hook set, if any. */
    private static final class GatedRegionSource extends MmapRegionSource {
        final AtomicReference<Runnable> beforeMap = new AtomicReference<Runnable>();
        final AtomicReference<Runnable> beforeUnmap = new AtomicReference<Runnable>();
        final List<List<Long>> mapped = new CopyOnWriteArrayList<List<Long>>();
        final List<List<Long>> unmapped = new CopyOnWriteArrayList<List<Long>>();

        GatedRegionSource() {
            super(UnpooledByteBufAllocator.DEFAULT);
        }

        @Override
        AbstractByteBuf allocateRegion(int size, int alignment) {
            runOnce(beforeMap);
            AbstractByteBuf region = super.allocateRegion(size, alignment);
            mapped.add(Arrays.asList(Roots.address(region), (long) size));
            return region;
        }

        @Override
        void unmap(long address, int length) {
            try {
                runOnce(beforeUnmap);
            } finally {
                // also when BlockHound reports the hook: the region must not stay mapped
                super.unmap(address, length);
                unmapped.add(Arrays.asList(address, (long) length));
            }
        }
    }
}
