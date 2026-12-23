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
import io.netty.util.concurrent.AbstractScheduledEventExecutor;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.ScheduledFuture;
import io.netty.util.concurrent.Ticker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.netty.incubator.allocator.PageStoreAllocators.IDLE_DELAY_NANOS;
import static io.netty.incubator.allocator.PageStoreAllocators.assumePooled;
import static io.netty.incubator.allocator.PageStoreAllocators.assumeThreadLocalHeaps;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The purge task, on an executor the test runs by hand and whose clock is the store's. The test thread is not a
 * {@code FastThreadLocalThread}: it allocates from the stripes.
 */
class PageStorePurgeTaskTest {
    /** The task's period: the store's check interval, a quarter of the idle delay. */
    private static final long CHECK_NANOS = IDLE_DELAY_NANOS / 4;
    /** More runs than any of these needs: a task that does not stop fails instead of hanging. */
    private static final int MAX_RUNS = 1000;

    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();

    private final MockTicker ticker = Ticker.newMockTicker();
    private final ManualExecutor executor = new ManualExecutor(ticker);
    /** Buffers out across steps that can fail. */
    private final List<ByteBuf> held = new ArrayList<ByteBuf>();

    @AfterEach
    void releaseHeld() {
        release(held);
    }

    /**
     * Runs only when its creating thread says so, on the clock it is given; can refuse a task, or queue it and then
     * throw. Netty-transport's manual loop is out of reach: that module depends on this one for its tests.
     */
    static final class ManualExecutor extends AbstractScheduledEventExecutor {
        private final Thread thread = Thread.currentThread();
        private final Queue<Runnable> submitted = new ConcurrentLinkedQueue<Runnable>();
        private final MockTicker ticker;
        boolean refuses;
        boolean throwsAfterQueueing;

        ManualExecutor(MockTicker ticker) {
            this.ticker = ticker;
        }

        /** What another thread scheduled is seen only after {@link #runNow}. */
        boolean isScheduled() {
            return nextScheduledTaskDeadlineNanos() != -1;
        }

        /** Takes in what other threads scheduled, then runs what is due: nothing may escape a run. */
        void runNow() {
            for (Runnable task; (task = submitted.poll()) != null;) {
                task.run();
            }
            long now = ticker.nanoTime();
            for (Runnable task; (task = pollScheduledTask(now)) != null;) {
                task.run();
                // the executor only stores what a task throws
                assertThat(((Future<?>) task).cause()).isNull();
            }
        }

        /** One check interval later. */
        void runOnce() {
            runOnce(CHECK_NANOS);
        }

        /** {@code checkNanos} later: for a store with an idle delay of its own. */
        void runOnce(long checkNanos) {
            ticker.advance(checkNanos, TimeUnit.NANOSECONDS);
            runNow();
        }

        void runUntilStopped() {
            // what another thread scheduled reaches the scheduled queue only once run
            runNow();
            for (int runs = 0; isScheduled(); runs++) {
                assertThat(runs).isLessThan(MAX_RUNS);
                runOnce();
            }
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            if (refuses) {
                throw new RejectedExecutionException("refused on purpose");
            }
            ScheduledFuture<?> future = super.schedule(command, delay, unit);
            if (throwsAfterQueueing) {
                throwsAfterQueueing = false;
                throw new Error("thrown on purpose");
            }
            return future;
        }

        @Override
        public Ticker ticker() {
            return ticker;
        }

        @Override
        public void execute(Runnable command) {
            submitted.add(command);
        }

        @Override
        public boolean inEventLoop(Thread thread) {
            return thread == this.thread;
        }

        @Override
        public boolean isShuttingDown() {
            return false;
        }

        @Override
        public Future<?> shutdownGracefully(long quietPeriod, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<?> terminationFuture() {
            throw new UnsupportedOperationException();
        }

        @Override
        @Deprecated
        public void shutdown() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return false;
        }
    }

    @ParameterizedTest
    @EnumSource(Memory.class)
    void theTaskAloneGivesMemoryBackABatchARunAndAFreedSpanStartsItAgain(Memory memory) {
        AdaptiveByteBufAllocator alloc = newAllocator(memory);
        held.addAll(segments(alloc, memory, 1));
        // more segments than one batch makes native calls for
        release(segments(alloc, memory, 24));
        assertThat(executor.isScheduled()).isTrue();

        int shrinkingRuns = 0;
        for (int runs = 0; executor.isScheduled(); runs++) {
            assertThat(runs).isLessThan(MAX_RUNS);
            long before = used(alloc);
            executor.runOnce();
            if (used(alloc) < before) {
                shrinkingRuns++;
            }
        }
        assertThat(used(alloc)).isEqualTo(memory.config().segmentSize);
        assertThat(shrinkingRuns).isGreaterThan(1);

        release(held);
        assertThat(executor.isScheduled()).isTrue();
        executor.runUntilStopped();
        assertThat(used(alloc)).isZero();
    }

    /**
     * A burst of small buffers, few enough for the stripe to keep their chunks, leaves nothing freed in the store:
     * only the task, releasing the chunks of the stripe's idle size class, frees them. All is back once the whole purge
     * delay a user sets, four times the store's, passed with no allocation, and the task stops. With the default
     * configuration: under the hour of the other tests' delay, a fixed wait of 10 seconds would pass.
     */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void aBurstOnAStripeComesBackWithinThePurgeDelayWithNoAllocation(Memory memory) {
        PageStoreConfig direct = PageStoreConfig.directDefaults();
        AdaptiveByteBufAllocator alloc = newAllocator(memory, direct, PageStoreConfig.heapDefaults());
        for (int i = 0; i < 100; i++) {
            held.add(allocate(alloc, memory, 1024));
        }
        release(held);
        assertThat(used(alloc)).isPositive();
        assertThat(executor.isScheduled()).isTrue();

        long end = ticker.nanoTime() + 4 * direct.idleDelayNanos;
        while (ticker.nanoTime() < end) {
            executor.runOnce(direct.purgeCheckNanos);
        }

        assertThat(used(alloc)).isZero();
        executor.runUntilStopped();
    }

    /** The buffer outlives the sweep that the end of its thread armed: then its release alone arms another. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void aBufferReleasedLongAfterItsThreadEndedComesBack(Memory memory) throws Exception {
        assumeThreadLocalHeaps();
        AdaptiveByteBufAllocator alloc = newAllocator(memory);
        TestThreads.runOnThread(true, () -> held.add(allocate(alloc, memory, 1024)));

        executor.runUntilStopped();
        assertThat(used(alloc)).isPositive();

        release(held);
        executor.runUntilStopped();
        assertThat(used(alloc)).isZero();
    }

    @ParameterizedTest
    @EnumSource(Memory.class)
    void theTaskAndAnAllocatingThreadTogether(Memory memory) throws Exception {
        AdaptiveByteBufAllocator alloc = newAllocator(memory);
        int segment = memory.config().segmentSize;
        assumePooled(segment);
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean done = new AtomicBoolean();
        TestThreads.Started worker = TestThreads.start(false, () -> {
            started.countDown();
            for (int i = 0; !done.get(); i++) {
                ByteBuf small = allocate(alloc, memory, 1024).writeInt(i);
                ByteBuf large = allocate(alloc, memory, segment).writeInt(i);
                int fromSmall = small.readInt();
                int fromLarge = large.readInt();
                assertThat(small.release()).isTrue();
                assertThat(large.release()).isTrue();
                assertThat(fromSmall).isEqualTo(i);
                assertThat(fromLarge).isEqualTo(i);
            }
        });
        try {
            started.await();
            for (int runs = 0; runs < 100; runs++) {
                executor.runOnce();
                Thread.yield();
            }
        } finally {
            done.set(true);
            worker.join();
        }

        executor.runUntilStopped();

        assertThat(used(alloc)).isZero();
    }

    @ParameterizedTest
    @EnumSource(Memory.class)
    void closeWithATaskQueuedStopsIt(Memory memory) {
        AdaptiveByteBufAllocator alloc = newAllocator(memory);
        // left out across the close: its segment is never given back
        held.addAll(segments(alloc, memory, 1));
        release(segments(alloc, memory, 1));
        assertThat(executor.isScheduled()).isTrue();

        // on the executor's own thread
        alloc.close();
        executor.runOnce();
        assertThat(executor.isScheduled()).isFalse();

        release(held);
        assertThat(executor.isScheduled()).isFalse();
        alloc.close();
    }

    /**
     * The task's batch is stopped inside the native free of a region: a close on another thread refuses new regions at
     * once but returns only after the batch.
     */
    @Test
    void closeWaitsForARunningBatch() throws Exception {
        AtomicReference<Runnable> onFree = new AtomicReference<Runnable>();
        RuntimeException noMemory = new RuntimeException("no memory on purpose");
        boolean[] refuse = new boolean[1];
        MemorySource hooked = PageStoreCrossThreadTest.hookingFirstFree(() -> onFree.get().run());
        MemorySource memory = (initialCapacity, maxCapacity) -> {
            if (refuse[0]) {
                throw noMemory;
            }
            return hooked.allocate(initialCapacity, maxCapacity);
        };
        PageStoreConfig config = Geometry.DEFAULTS.direct;
        assumePooled(config.segmentSize);
        AdaptivePoolingAllocator alloc =
                new AdaptivePoolingAllocator(memory, true, true, null, config, ticker, executor);
        alloc.allocate(config.segmentSize, config.segmentSize).release();
        // true until the close is seen to wait: a throw in the hook is caught by the task
        boolean[] closedEarly = {true};
        AtomicReference<TestThreads.Started> closing = new AtomicReference<TestThreads.Started>();
        onFree.set(() -> {
            refuse[0] = true;
            TestThreads.Started close = TestThreads.start(false, alloc::close);
            closing.set(close);
            // until the close refuses a new region, or ends
            while (close.thread().isAlive()) {
                try {
                    alloc.allocate(config.segmentSize, config.segmentSize);
                } catch (IllegalStateException closed) {
                    break;
                } catch (RuntimeException e) {
                    assertThat(e).isSameAs(noMemory);
                    Thread.yield();
                }
            }
            closedEarly[0] = !close.thread().isAlive();
        });

        try {
            ticker.advance(IDLE_DELAY_NANOS, TimeUnit.NANOSECONDS);
            executor.runNow();

            assertThat(closing.get()).as("the task freed no region").isNotNull();
            closing.get().join();
            assertThat(closedEarly[0]).isFalse();
            assertThat(alloc.usedMemory()).isZero();
        } finally {
            alloc.close();
        }
    }

    /** Refused, then queued and thrown: neither escapes, the next purge check tries again, no task is left behind. */
    @ParameterizedTest
    @EnumSource(Memory.class)
    void aScheduleThatThrowsDoesNotEscapeAndIsTriedAgain(Memory memory) {
        AdaptiveByteBufAllocator alloc = newAllocator(memory);
        int segment = memory.config().segmentSize;
        executor.refuses = true;
        release(segments(alloc, memory, 2));
        assertThat(executor.isScheduled()).isFalse();
        // allocations alone, as without a task
        ticker.advance(2 * IDLE_DELAY_NANOS, TimeUnit.NANOSECONDS);
        allocate(alloc, memory, segment).release();
        assertThat(used(alloc)).isEqualTo(segment);

        executor.refuses = false;
        executor.throwsAfterQueueing = true;
        allocate(alloc, memory, segment).release();
        assertThat(executor.throwsAfterQueueing).isFalse();
        executor.runUntilStopped();
        assertThat(used(alloc)).isZero();
    }

    @Test
    void aPurgeThatThrowsInTheTaskEndsTheSweepAndNotTheTask() {
        assumeMapped(Memory.DIRECT_MAPPED);
        HookedRegionSource[] source = new HookedRegionSource[1];
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator(true, true,
                Geometry.FOUR_SEGMENT_REGIONS.direct, Geometry.FOUR_SEGMENT_REGIONS.heap, a -> {
                    source[0] = new HookedRegionSource(a);
                    return source[0];
                }, ticker, executor));
        int segment = Geometry.FOUR_SEGMENT_REGIONS.direct.segmentSize;
        release(segments(alloc, Memory.DIRECT_MAPPED, 2));
        source[0].failNextPurge(new Error("purge failed on purpose"));

        executor.runUntilStopped();
        assertThat(used(alloc)).isEqualTo(2L * segment);

        allocate(alloc, Memory.DIRECT_MAPPED, segment).release();
        executor.runUntilStopped();
        assertThat(used(alloc)).isZero();
    }

    private static void assumeMapped(Memory memory) {
        assumeTrue(!memory.mapped || PageStoreAllocators.directRegionsAreMapped(),
                "mmap regions are not linked in this execution");
    }

    private AdaptiveByteBufAllocator newAllocator(Memory memory) {
        return newAllocator(memory, Geometry.DEFAULTS.direct, Geometry.DEFAULTS.heap);
    }

    private AdaptiveByteBufAllocator newAllocator(Memory memory, PageStoreConfig direct, PageStoreConfig heap) {
        assumeMapped(memory);
        return closer.add(new AdaptiveByteBufAllocator(true, true, direct, heap,
                memory.mapped ? PageStoreAllocators.mmapWhereLinked() : null, ticker, executor));
    }

    private static ByteBuf allocate(AdaptiveByteBufAllocator alloc, Memory memory, int size) {
        return memory.direct ? alloc.directBuffer(size) : alloc.heapBuffer(size);
    }

    /** {@code count} buffers of a whole segment each. */
    private static List<ByteBuf> segments(AdaptiveByteBufAllocator alloc, Memory memory, int count) {
        assumePooled(memory.config().segmentSize);
        List<ByteBuf> buffers = new ArrayList<ByteBuf>();
        for (int i = 0; i < count; i++) {
            buffers.add(allocate(alloc, memory, memory.config().segmentSize));
        }
        return buffers;
    }

    private static void release(List<ByteBuf> buffers) {
        for (ByteBuf buf : buffers) {
            assertThat(buf.release()).isTrue();
        }
        buffers.clear();
    }

    private static long used(AdaptiveByteBufAllocator alloc) {
        return alloc.usedDirectMemory() + alloc.usedHeapMemory();
    }
}
