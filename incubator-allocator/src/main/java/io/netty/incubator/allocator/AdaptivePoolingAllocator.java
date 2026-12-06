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
import io.netty.util.NettyRuntime;
import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.concurrent.FastThreadLocalThread;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.MathUtil;
import io.netty.util.internal.ObjectUtil;
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.SystemPropertyUtil;
import io.netty.util.internal.ThreadExecutorMap;
import io.netty.util.internal.UnstableApi;

import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.StampedLock;

/**
 * A pooling allocator that follows an anti-generational hypothesis: buffers die young, so memory is kept close to the
 * thread that allocated it and handed out again as soon as it comes back.
 * <p>
 * All memory comes from the allocator's {@link PageStore} as spans of its slices. Up to the largest size class ({@link
 * SizeClassTable#SIZES}) a span is a {@link SizeClassedChunk}, cut into slots of one size class and allocated from by
 * one {@link SizeClassMagazine} at a time. Above it, up to a segment, a span holds one buffer ({@link
 * Heap#allocateLarge}); larger still, or when no span can be had, a {@link OneShotChunk} holds it alone.
 * <p>
 * Magazines are grouped into stripe {@link Heap}s, each under one lock, picked by thread id; more stripes are used
 * when threads collide on the lock. A {@link FastThreadLocalThread} gets a lock-free {@link Heap} of its own.
 * <p>
 * A buffer released by the thread that owns its chunk returns to it directly; from any other thread, its slot goes on
 * the chunk's lock-free free list and a note is left for the owner.
 */
@UnstableApi
final class AdaptivePoolingAllocator {
    private static final int LOW_MEM_THRESHOLD = 512 * 1024 * 1024;
    static final boolean IS_LOW_MEM = SystemPropertyUtil.getBoolean(
            "io.netty.allocator.pagestore.lowMemory",
            Runtime.getRuntime().maxMemory() <= LOW_MEM_THRESHOLD);

    private static final boolean DISABLE_THREAD_LOCAL_MAGAZINES_ON_LOW_MEM = SystemPropertyUtil.getBoolean(
            "io.netty.allocator.pagestore.disableThreadLocalMagazinesOnLowMemory", true);
    static final boolean THREAD_LOCAL_HEAPS = !IS_LOW_MEM || !DISABLE_THREAD_LOCAL_MAGAZINES_ON_LOW_MEM;

    private static final AtomicReferenceFieldUpdater<AdaptivePoolingAllocator, Heap[]> STRIPES =
            AtomicReferenceFieldUpdater.newUpdater(AdaptivePoolingAllocator.class, Heap[].class, "stripes");
    private static final AtomicReferenceFieldUpdater<AdaptivePoolingAllocator, SizeClassedChunk> ABANDONED =
            AtomicReferenceFieldUpdater.newUpdater(AdaptivePoolingAllocator.class, SizeClassedChunk.class, "abandoned");
    private static final int EXPANSION_ATTEMPTS = 3;
    private static final int MAX_STRIPES = IS_LOW_MEM ? 1 :
            MathUtil.safeFindNextPositivePowerOfTwo(NettyRuntime.availableProcessors() * 2);
    private static final int INITIAL_STRIPES = 1;
    /** Up to this size a buffer goes to its heap directly; above it, through {@link #allocateFallback}. */
    static final int MAX_POOLED_BUF_SIZE = IS_LOW_MEM ? 256 * 1024 : 1024 * 1024;

    /**
     * {@code io.netty.allocator.pagestore.chunkPurgeInterval}: chunks' worth of allocations between a size-class
     * magazine applying the notes of other threads and counting for the heap's decay clock.
     */
    private static final long CHUNK_PURGE_INTERVAL = Math.max(1, SystemPropertyUtil.getLong(
            "io.netty.allocator.pagestore.chunkPurgeInterval", 4L));

    /**
     * {@code io.netty.allocator.pagestore.magazineBufferQueueCapacity}: {@link AdaptiveByteBuf} objects a stripe keeps
     * for reuse (the objects only, not their memory).
     */
    private static final int MAGAZINE_BUFFER_QUEUE_CAPACITY = SystemPropertyUtil.getInt(
            "io.netty.allocator.pagestore.magazineBufferQueueCapacity", 1024);

    static {
        if (MAGAZINE_BUFFER_QUEUE_CAPACITY < 2) {
            throw new IllegalArgumentException("MAGAZINE_BUFFER_QUEUE_CAPACITY: " + MAGAZINE_BUFFER_QUEUE_CAPACITY
                    + " (expected: >= " + 2 + ')');
        }
    }

    private static final int SIZE_CLASSES_COUNT = SizeClassTable.SIZES_COUNT;

    /** Largest size served by a size class in low-memory mode: the size classes above it are not pooled there. */
    static final int LOW_MEM_MAX_SIZE_CLASS = 16896;

    private static final int POOLED_SIZE_CLASSES_COUNT =
            IS_LOW_MEM ? SizeClassTable.sizeClassIndex(LOW_MEM_MAX_SIZE_CLASS) + 1 : SIZE_CLASSES_COUNT;

    private final MemorySource memory;
    private final LongAdder usedMemory = new LongAdder();
    /**
     * The stripes, a power of two: replaced by one twice as long, up to {@link #MAX_STRIPES}, when threads that found
     * every stripe busy ask for it.
     */
    private volatile Heap[] stripes;

    private final FastThreadLocal<Heap> threadLocalHeap;

    final SizeClassTable table;
    final PageStore pageStore;
    /**
     * The largest buffer that is a span of slices, a whole segment; above it, consecutive whole segments ({@link
     * PageStore#claimSegments}). In low-memory mode only the sizes {@link #storeServes} says.
     */
    private final int largeSpanLimit;
    /** Chunks abandoned since the last pass, a stack linked through {@code nextAbandoned}: see {@link #abandon}. */
    private volatile SizeClassedChunk abandoned;
    /** Store's purger only: abandoned chunks with buffers still out, linked through {@code nextAbandoned}. */
    private SizeClassedChunk waiting;

    /** {@code mmap} {@code null}: one-segment regions from {@code memory} (see {@link PageStore#PageStore}). */
    AdaptivePoolingAllocator(MemorySource memory, boolean useCacheForNonEventLoopThreads,
                             MmapRegionSource mmap, PageStoreConfig config, Ticker ticker) {
        table = new SizeClassTable(config);
        checkSizeClassSpansFit(config, table);
        pageStore = new PageStore(this, config, memory, mmap, ticker);
        largeSpanLimit = config.segmentSize;
        this.memory = ObjectUtil.checkNotNull(memory, "memory");
        Heap[] initial = new Heap[INITIAL_STRIPES];
        for (int i = 0; i < initial.length; i++) {
            initial[i] = new Heap(this, new StampedLock(), null);
        }
        stripes = initial;

        threadLocalHeap = THREAD_LOCAL_HEAPS ? new FastThreadLocal<Heap>() {
            @Override
            protected Heap initialValue() {
                if (useCacheForNonEventLoopThreads || ThreadExecutorMap.currentExecutor() != null) {
                    return new Heap(AdaptivePoolingAllocator.this, null, Thread.currentThread());
                }
                return null;
            }

            @Override
            protected void onRemoval(final Heap heap) throws Exception {
                if (heap != null) {
                    heap.close();
                }
            }
        } : null;
        if (PlatformDependent.isJfrEnabled()) {
            PageStoreJfr.poll();
        }
    }

    private static void checkSizeClassSpansFit(PageStoreConfig config, SizeClassTable table) {
        int largest = SizeClassTable.SIZES[SIZE_CLASSES_COUNT - 1];
        if (largest > config.segmentSize) {
            throw new IllegalArgumentException("segmentSize " + config.segmentSize + " cannot hold a buffer of "
                    + largest + " (slices of " + config.sliceSize + ')');
        }
        for (int i = 0; i < SIZE_CLASSES_COUNT; i++) {
            int slotsPerChunk = table.slots[i];
            if (slotsPerChunk > SlotFreeList.MAX_SLOTS) {
                throw new IllegalArgumentException("chunks of " + SizeClassTable.SIZES[i] + "-byte buffers would hold "
                        + slotsPerChunk + ", more than " + SlotFreeList.MAX_SLOTS + " (slices of "
                        + config.sliceSize + ')');
            }
        }
    }

    ByteBuf allocate(int size, int maxCapacity) {
        return allocate(size, maxCapacity, Thread.currentThread(), null);
    }

    private AdaptiveByteBuf allocate(int size, int maxCapacity, Thread currentThread, AdaptiveByteBuf buf) {
        AdaptiveByteBuf allocated = null;
        if (size <= MAX_POOLED_BUF_SIZE) {
            final int index = SizeClassTable.sizeClassIndex(size);
            // Above the size classes: a thread with its own heap never takes a stripe lock for these either.
            if (index < POOLED_SIZE_CLASSES_COUNT || !IS_LOW_MEM) {
                Heap heap = null;
                if (THREAD_LOCAL_HEAPS && FastThreadLocalThread.currentThreadWillCleanupFastThreadLocals()) {
                    heap = threadLocalHeap.get();
                }
                allocated = heap != null ? allocateOwned(heap, index, size, maxCapacity, buf)
                        : allocateShared(index, size, maxCapacity, currentThread, buf);
            }
        }
        if (allocated == null) {
            allocated = allocateFallback(size, maxCapacity, buf);
        }
        return allocated;
    }

    /** The owner thread's heap, no lock: the same size-class/large split a stripe makes under its lock. */
    private static AdaptiveByteBuf allocateOwned(Heap heap, int sizeClassIndex, int size, int maxCapacity,
                                                  AdaptiveByteBuf buf) {
        if (sizeClassIndex < SIZE_CLASSES_COUNT) {
            AdaptiveByteBuf result = heap.allocateSizeClass(sizeClassIndex, size, maxCapacity, buf);
            assert result != null : "owner allocation must always succeed";
            return result;
        }
        return heap.allocateLarge(size, maxCapacity, buf, buf != null);
    }

    /**
     * A stripe's slot or span, from {@link Heap#tryAllocate}; a stripe whose lock is busy or whose allocation fails
     * is skipped. Returns {@code null} when no stripe can serve it, after {@link #EXPANSION_ATTEMPTS} expansions or
     * once none can be added: the caller then allocates unpooled ({@link #allocateFallback}).
     */
    private AdaptiveByteBuf allocateShared(int sizeClassIndex, int size, int maxCapacity,
                                             Thread currentThread, AdaptiveByteBuf buf) {
        int threadIdx = threadIndex(currentThread);
        int expansions = 0;
        Heap[] current;
        do {
            current = stripes;
            int scanLength = current.length;
            int mask = scanLength - 1;
            int start = threadIdx & mask;
            for (int i = 0, m = scanLength << 1; i < m; i++) {
                AdaptiveByteBuf result = current[(start + i) & mask]
                        .tryAllocate(sizeClassIndex, size, maxCapacity, buf);
                if (result != null) {
                    return result;
                }
            }
            expansions++;
        } while (expansions <= EXPANSION_ATTEMPTS && tryExpandStripes(current));

        return null;
    }

    /**
     * Replaces the stripes a scan found busy by a copy twice as long; whether the scan should go again. A thread that
     * loses the race drops its new stripes.
     */
    private boolean tryExpandStripes(Heap[] observed) {
        Heap[] current = stripes;
        if (current != observed) {
            return true;
        }
        if (current.length >= MAX_STRIPES) {
            return false;
        }
        Heap[] grown = Arrays.copyOf(current, current.length << 1);
        for (int i = current.length; i < grown.length; i++) {
            grown[i] = new Heap(this, new StampedLock(), null);
        }
        STRIPES.compareAndSet(this, current, grown);
        return true;
    }

    /**
     * For {@link PageStore#reclaim}: {@code held}, else the calling thread's own heap, and every stripe whose lock is
     * free give back their empty chunks; other threads' heaps stay as they are.
     */
    void releaseEmptyChunks(Heap held) {
        Heap own = held != null ? held : ownHeapOfCurrentThread();
        if (own != null) {
            own.releaseEmptyChunks();
        }
        for (Heap stripe : stripes) {
            if (stripe == own) {
                continue;
            }
            stripe.tryReleaseEmptyChunks();
        }
    }

    /** The calling thread's own heap if it has one, never made here. */
    private Heap ownHeapOfCurrentThread() {
        return THREAD_LOCAL_HEAPS && FastThreadLocalThread.currentThreadWillCleanupFastThreadLocals()
                ? threadLocalHeap.getIfExists() : null;
    }

    /**
     * Whether the store serves a buffer above {@link #MAX_POOLED_BUF_SIZE}, rather than the OS allocator: always,
     * except in low-memory mode, where only while the store has mapped regions.
     */
    private boolean storeServes() {
        return !IS_LOW_MEM || pageStore.hasMappedRegions();
    }

    private AdaptiveByteBuf allocateFallback(int size, int maxCapacity, AdaptiveByteBuf buf) {
        if (size > MAX_POOLED_BUF_SIZE && size <= largeSpanLimit && storeServes()) {
            AdaptiveByteBuf spanned = allocateLargeSpan(size, maxCapacity, buf);
            if (spanned != null) {
                return spanned;
            }
        }
        return allocateOneShot(size, maxCapacity, buf, null);
    }

    /**
     * A one-shot chunk for this buffer alone, never a span, so a span magazine can fall back to it. {@code heap}
     * ({@code null} if none) is as for {@link PageStore#reclaim}.
     */
    private AdaptiveByteBuf allocateOneShot(int size, int maxCapacity, AdaptiveByteBuf buf, Heap heap) {
        // the purge runs from the heaps' allocation paths; these buffers pass through none, so they run it too
        PageStore store = pageStore;
        store.purgeIfDue(store.nanoTime());
        if (buf == null) {
            buf = newFallbackBuffer();
        }
        OneShotChunk chunk = size > largeSpanLimit && storeServes() ? newStoreOneShot(size, heap) : null;
        if (chunk == null) {
            chunk = new OneShotChunk(allocateOwn(size, maxCapacity, heap), this, null, 0, 0);
            memoryCommitted(chunk.delegateAddress, chunk.capacity, chunk.delegate.isDirect(), false, false);
        }
        boolean initialized = false;
        try {
            buf.init(chunk.delegate, chunk, chunk.base, size, size, maxCapacity);
            initialized = true;
        } finally {
            if (!initialized) {
                chunk.releaseBytes(0, size);
            }
        }
        return buf;
    }

    /**
     * If the direct memory limit refuses it, the store gives back what it holds free ({@link PageStore#reclaim}) and
     * the allocation is tried once more.
     */
    private AbstractByteBuf allocateOwn(int size, int maxCapacity, Heap heap) {
        try {
            return memory.allocate(size, maxCapacity);
        } catch (OutOfMemoryError e) {
            if (!PageStore.reclaimCanServe(e, pageStore.hasMappedRegions())) {
                throw e;
            }
            pageStore.reclaim(heap);
            return memory.allocate(size, maxCapacity);
        }
    }

    /** A span of the calling thread's heap, or of a stripe; {@code null} when every stripe is busy. */
    private AdaptiveByteBuf allocateLargeSpan(int size, int maxCapacity, AdaptiveByteBuf buf) {
        Thread current = Thread.currentThread();
        if (THREAD_LOCAL_HEAPS && FastThreadLocalThread.currentThreadWillCleanupFastThreadLocals()) {
            Heap heap = threadLocalHeap.get();
            if (heap != null) {
                return heap.allocateLarge(size, maxCapacity, buf, buf != null);
            }
        }
        return allocateShared(SIZE_CLASSES_COUNT, size, maxCapacity, current, buf);
    }

    /** A one-shot chunk of consecutive whole segments of the page store; {@code null} when no region can hold them. */
    private OneShotChunk newStoreOneShot(int size, Heap heap) {
        PageStore store = pageStore;
        int segmentSize = store.config.segmentSize;
        int segmentCount = (int) ((size + (long) segmentSize - 1) / segmentSize);
        long location = store.claimSegments(segmentCount, heap);
        if (location < 0) {
            return null;
        }
        Region region = store.region(location);
        int firstSegment = store.firstSegment(location);
        boolean made = false;
        try {
            OneShotChunk chunk = new OneShotChunk(region.buffer, this, region, firstSegment, segmentCount);
            made = true;
            return chunk;
        } finally {
            if (!made) {
                region.releaseSegments(firstSegment, segmentCount);
            }
        }
    }

    private static AdaptiveByteBuf newFallbackBuffer() {
        return new AdaptiveByteBuf(null);
    }

    void reallocate(int size, int maxCapacity, AdaptiveByteBuf into) {
        AdaptiveByteBuf result = allocate(size, maxCapacity, Thread.currentThread(), into);
        assert result == into : "Re-allocation created separate buffer instance";
    }

    /**
     * The {@link PageStore}'s committed slices or whole regions and the one-shot allocations, between {@link
     * #memoryCommitted} and {@link #memoryReleased}; carved chunks and spans fire no such event.
     */
    long usedMemory() {
        return usedMemory.sum();
    }

    /** {@code bytes} of memory at {@code address} were just committed: a one-shot allocation, or shared slices. */
    void memoryCommitted(long address, int bytes, boolean direct, boolean pooled, boolean threadLocal) {
        usedMemory.add(bytes);
        MemoryEvents.allocated(address, bytes, direct, pooled, threadLocal);
    }

    /** As {@link #memoryCommitted}, for memory about to be released back to the OS or the {@link PageStore}. */
    void memoryReleased(long address, int bytes, boolean direct, boolean pooled) {
        usedMemory.add(-bytes);
        MemoryEvents.freed(address, bytes, direct, pooled);
    }

    @SuppressWarnings({"FinalizeDeclaration", "deprecation"})
    @Override
    protected void finalize() throws Throwable {
        try {
            free();
        } finally {
            super.finalize();
        }
    }

    /** Frees the calling thread's heap, the striped heaps and the store's regions. Only with no live buffer. */
    void close() {
        if (threadLocalHeap != null) {
            threadLocalHeap.remove();
        }
        free();
    }

    private void free() {
        Throwable failure = null;
        try {
            for (Heap stripe : stripes) {
                try {
                    stripe.close();
                } catch (Throwable t) {
                    if (failure == null) {
                        failure = t;
                    } else {
                        failure.addSuppressed(t);
                    }
                }
            }
        } finally {
            try {
                pageStore.close();
            } catch (Throwable t) {
                if (failure == null) {
                    failure = t;
                } else {
                    failure.addSuppressed(t);
                }
            }
        }
        if (failure != null) {
            PlatformDependent.throwException(failure);
        }
    }

    /** Any thread, for a chunk whose heap closed with buffers out: the store's purger owns it from now on. */
    private void abandon(SizeClassedChunk chunk) {
        SizeClassedChunk head;
        do {
            head = abandoned;
            chunk.nextAbandoned = head;
        } while (!ABANDONED.compareAndSet(this, head, chunk));
        PageStore store = pageStore;
        store.armPurge(store.nanoTime());
    }

    /**
     * Store's purger: takes the abandoned chunks whole; those with all buffers back give their spans back, the rest
     * wait: true if any does, and the store arms the next pass. A buffer of a dead heap that is never released keeps
     * a pass per purge delay running.
     */
    boolean drainAbandonedChunks() {
        SizeClassedChunk taken = abandoned == null ? null : ABANDONED.getAndSet(this, null);
        if (taken == null && waiting == null) {
            return false;
        }
        SizeClassedChunk kept = retainBusyAbandonedChunks(waiting, null);
        kept = retainBusyAbandonedChunks(taken, kept);
        waiting = kept;
        return kept != null;
    }

    /** Purger: gives back the spans it can of the chain from {@code chunk}; returns the rest pushed on {@code kept}. */
    private static SizeClassedChunk retainBusyAbandonedChunks(SizeClassedChunk chunk, SizeClassedChunk kept) {
        while (chunk != null) {
            SizeClassedChunk next = chunk.nextAbandoned;
            if (chunk.magazine.heap.tryReleaseAbandonedSpan(chunk)) {
                chunk.nextAbandoned = null;
            } else {
                chunk.nextAbandoned = kept;
                kept = chunk;
            }
            chunk = next;
        }
        return kept;
    }

    /**
     * One thread's heap, or one stripe shared by the threads without one: a magazine per size class in use, its chunks
     * and the buffer objects. It owns chunks and spans, never their segments. {@code lock} is {@code null} for a
     * thread-local heap ({@code owner} non-null), a {@link StampedLock} for a stripe. The owner thread calls {@link
     * #allocateSizeClass} and {@link #allocateLarge} directly; a stripe's {@link #tryAllocate} and {@link
     * #releaseFromNonOwner} take its {@code tryWriteLock} first.
     */
    static final class Heap {
        /** At most one decay per this interval. */
        private static final long DECAY_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);
        /**
         * Allocations between two checks of the decay interval; the store's purge check, which reads the clock, runs
         * on every count.
         */
        private static final long DECAY_MIN_ALLOCATIONS = 10000;
        /** A span counts as its size in units of the smallest size class. */
        private static final int COUNT_SHIFT = 5;
        private static final int KEPT_EMPTY_BYTES = 4 * 1024 * 1024;

        private final StampedLock lock;
        final Thread owner;
        final AdaptivePoolingAllocator allocator;
        final PageStore store;
        private final int segmentSlices;
        private final int sliceShift;

        private SizeClassMagazine[] magazines;
        private final PendingChunks notes = new PendingChunks();
        final BufferPool pool;
        /** Round robin over the spans' colours; single writer, the heap's owner or lock holder. */
        private int nextSpanColour;
        private long allocationsSinceCheck;
        private long lastDecayNanos;
        /** Of every magazine's kept empty chunks; owner thread or stripe lock holder only. */
        private long keptEmptyBytes;

        Heap(AdaptivePoolingAllocator allocator, StampedLock lock, Thread owner) {
            this.allocator = allocator;
            this.store = allocator.pageStore;
            lastDecayNanos = store.nanoTime();
            this.lock = lock;
            this.owner = owner;
            segmentSlices = store.config.slicesPerSegment();
            sliceShift = store.config.sliceShift;
            pool = new BufferPool(owner, MAGAZINE_BUFFER_QUEUE_CAPACITY);
        }

        boolean tryReserveKeptEmpty(long bytes) {
            if (keptEmptyBytes + bytes > KEPT_EMPTY_BYTES) {
                return false;
            }
            keptEmptyBytes += bytes;
            return true;
        }

        void cancelKeptEmptyReservation(long bytes) {
            keptEmptyBytes -= bytes;
            assert keptEmptyBytes >= 0;
        }

        private SizeClassMagazine magazine(int sizeClassIndex) {
            SizeClassMagazine[] mags = magazines;
            SizeClassMagazine mag;
            if (mags == null || (mag = mags[sizeClassIndex]) == null) {
                mag = newMagazine(sizeClassIndex);
            }
            return mag;
        }

        // out of line: the allocation fast path must not carry the magazine's construction
        private SizeClassMagazine newMagazine(int sizeClassIndex) {
            SizeClassMagazine[] mags = magazines;
            if (mags == null) {
                mags = new SizeClassMagazine[SIZE_CLASSES_COUNT];
                magazines = mags;
            }
            SizeClassMagazine mag = new SizeClassMagazine(this, sizeClassIndex);
            mags[sizeClassIndex] = mag;
            return mag;
        }

        /**
         * The owner thread always succeeds; a stripe, under its lock, releases a fresh {@code buf} on
         * failure (unless reallocating) and returns {@code null} so its scan can move on.
         */
        AdaptiveByteBuf allocateSizeClass(int sizeClassIndex, int size, int maxCapacity, AdaptiveByteBuf buf) {
            SizeClassMagazine mag = magazine(sizeClassIndex);
            // before the slot, so a throw from the notes, decay or purge leaves nothing held
            mag.tick();
            boolean reallocate = buf != null;
            if (!reallocate) {
                buf = pool.take();
            }
            if (mag.allocate(size, maxCapacity, buf)) {
                if (reallocate) {
                    // Its slot is this heap's now, so is the object: freed in the same owner decision as the slot.
                    buf.pool = pool;
                }
                return buf;
            }
            if (!reallocate) {
                // Never initialised: no AllocateBuffer event, so no FreeBuffer event.
                pool.keep(buf);
            }
            return null;
        }

        /**
         * Above the size classes, up to a segment: a span of {@link PageStore#claimSpan}. No chunk object, nothing
         * kept for reuse: a release from any thread gives the span back at once ({@link Segment.LargeSpanChunk}).
         */
        AdaptiveByteBuf allocateLarge(int size, int maxCapacity, AdaptiveByteBuf buf, boolean reallocate) {
            if (buf == null) {
                buf = pool.take();
            }
            boolean allocated = false;
            try {
                allocateSpan(size, maxCapacity, buf);
                allocated = true;
                // The object follows its memory: moved to this heap's pool once it has the span.
                buf.pool = pool;
                return buf;
            } finally {
                if (!allocated && !reallocate) {
                    // Never initialised: no AllocateBuffer event, so no FreeBuffer event.
                    pool.keep(buf);
                }
            }
        }

        private void allocateSpan(int size, int maxCapacity, AdaptiveByteBuf buf) {
            int slices = (int) ((size + (1L << sliceShift) - 1) >>> sliceShift);
            if (slices > segmentSlices) {
                // Slices smaller than the buffer (a small configured segment size): a buffer of its own.
                allocator.allocateOneShot(size, maxCapacity, buf, this);
                return;
            }
            // before the claim: whatever the decay or the purge throw reaches an allocation that holds nothing yet
            recordAllocationsAndMaintain(size >>> COUNT_SHIFT);
            long location = store.claimSpan(slices, this);
            Segment segment = store.segment(location);
            int start = store.startSlice(location);
            // A segment has one chunk object for the spans of every thread-local heap, and one for every stripe's.
            Segment.LargeSpanChunk chunk = owner != null ? segment.threadLocalSpans : segment.sharedSpans;
            chunk.initBuffer(buf, start, slices, nextSpanColour++, size, maxCapacity);
        }

        void recordAllocationsAndMaintain(long allocations) {
            allocationsSinceCheck += allocations;
            if (allocationsSinceCheck < DECAY_MIN_ALLOCATIONS) {
                store.purgeIfDue(store.nanoTime());
                return;
            }
            allocationsSinceCheck = 0;
            long now = store.nanoTime();
            if (now - lastDecayNanos >= DECAY_INTERVAL_NANOS) {
                releaseIdle(now);
            } else {
                store.purgeIfDue(now);
            }
        }

        /** Caller holds the stripe lock, or is the owner thread. */
        void applyNotes() {
            Chunk cur = notes.takeAll();
            while (cur != null) {
                // Re-arm BEFORE processing: see PendingChunks#rearm.
                Chunk next = PendingChunks.rearm(cur);
                SizeClassedChunk chunk = (SizeClassedChunk) cur;
                chunk.magazine.slotReturned(chunk);
                cur = next;
            }
        }

        /**
         * The idle size classes give up their chunks ({@link SizeClassMagazine#releaseChunksIfIdle}), then the store
         * runs the purge pass it may be due for.
         */
        void releaseIdle(long now) {
            lastDecayNanos = now;
            allocationsSinceCheck = 0;
            SizeClassMagazine[] mags = magazines;
            if (mags != null) {
                for (SizeClassMagazine mag : mags) {
                    if (mag != null) {
                        mag.releaseChunksIfIdle();
                    }
                }
            }
            store.purgeIfDue(now);
        }

        AdaptiveByteBuf tryAllocate(int sizeClassIndex, int size, int maxCapacity, AdaptiveByteBuf buf) {
            long stamp = lock.tryWriteLock();
            if (stamp == 0) {
                return null;
            }
            try {
                return sizeClassIndex < SIZE_CLASSES_COUNT
                        ? allocateSizeClass(sizeClassIndex, size, maxCapacity, buf)
                        : allocateLarge(size, maxCapacity, buf, buf != null);
            } finally {
                lock.unlockWrite(stamp);
            }
        }

        void tryReleaseEmptyChunks() {
            long stamp = lock.tryWriteLock();
            if (stamp != 0) {
                try {
                    releaseEmptyChunks();
                } finally {
                    lock.unlockWrite(stamp);
                }
            }
        }

        /** Not the owner: under the stripe's lock; busy or none: the remote list, a note, then the object remotely. */
        void releaseFromNonOwner(SizeClassedChunk chunk, int offset, AdaptiveByteBuf buf) {
            StampedLock l = lock;
            long stamp = l == null ? 0 : l.tryWriteLock();
            if (stamp == 0) {
                chunk.pushRemoteFree(offset);
                notes.push(chunk);
                pool.returnRemotely(buf);
                return;
            }
            try {
                chunk.releaseSlotExclusive(offset);
                pool.keep(buf);
            } finally {
                l.unlockWrite(stamp);
            }
        }

        /** Purger, abandoned chunk: its span back if every slot is back, under this heap's lock; busy: next pass. */
        boolean tryReleaseAbandonedSpan(SizeClassedChunk chunk) {
            StampedLock l = lock;
            long stamp = l == null ? 0 : l.tryWriteLock();
            if (stamp == 0 && l != null) {
                return false;
            }
            try {
                if (!chunk.allFree()) {
                    return false;
                }
                chunk.releaseSpan();
                return true;
            } finally {
                if (stamp != 0) {
                    l.unlockWrite(stamp);
                }
            }
        }

        /** Every size class gives back its current chunk if empty, and every empty chunk it keeps. */
        void releaseEmptyChunks() {
            SizeClassMagazine[] mags = magazines;
            if (mags != null) {
                for (SizeClassMagazine mag : mags) {
                    if (mag != null) {
                        mag.releaseEmptyChunks();
                    }
                }
            }
        }

        /** The heap is gone: every magazine's chunks give their spans back, or are abandoned. */
        void close() {
            final StampedLock l = lock;
            long stamp = l != null ? l.writeLock() : 0;
            Throwable failure = null;
            try {
                if (magazines != null) {
                    for (int i = 0; i < SIZE_CLASSES_COUNT; i++) {
                        SizeClassMagazine mag = magazines[i];
                        if (mag != null) {
                            magazines[i] = null;
                            try {
                                mag.close();
                            } catch (Throwable t) {
                                if (failure == null) {
                                    failure = t;
                                } else {
                                    failure.addSuppressed(t);
                                }
                            }
                        }
                    }
                }
                // Nobody drains the notes any more: see SizeClassMagazine#close.
                notes.clear();
                assert failure != null || keptEmptyBytes == 0 : "kept empty bytes after close: " + keptEmptyBytes;
            } finally {
                if (l != null) {
                    l.unlockWrite(stamp);
                }
            }
            if (failure != null) {
                PlatformDependent.throwException(failure);
            }
        }
    }

    /**
     * An intrusive doubly linked list: the links live on the chunk, so removal and membership ({@code chunk.queue})
     * are O(1). Not concurrent: only the owning magazine touches it, holding the stripe lock or as the owner thread.
     */
    static final class ChunkQueue {
        Chunk head;
        private Chunk tail;
        int size;

        Chunk pollFront() {
            Chunk chunk = head;
            if (chunk != null) {
                remove(chunk);
            }
            return chunk;
        }

        void pushFront(Chunk chunk) {
            Chunk head = this.head;
            chunk.prevInQueue = null;
            chunk.nextInQueue = head;
            if (head != null) {
                head.prevInQueue = chunk;
            } else {
                tail = chunk;
            }
            this.head = chunk;
            chunk.queue = this;
            size++;
        }

        void pushBack(Chunk chunk) {
            Chunk tail = this.tail;
            chunk.nextInQueue = null;
            chunk.prevInQueue = tail;
            if (tail != null) {
                tail.nextInQueue = chunk;
            } else {
                head = chunk;
            }
            this.tail = chunk;
            chunk.queue = this;
            size++;
        }

        void remove(Chunk chunk) {
            Chunk prev = chunk.prevInQueue;
            Chunk next = chunk.nextInQueue;
            if (prev != null) {
                prev.nextInQueue = next;
            } else {
                head = next;
            }
            if (next != null) {
                next.prevInQueue = prev;
            } else {
                tail = prev;
            }
            chunk.prevInQueue = null;
            chunk.nextInQueue = null;
            chunk.queue = null;
            size--;
        }
    }

    /**
     * Chunks a releasing thread asked their owner to look at because it freed memory in a chunk whose queues it may
     * not touch. One per heap. A lock-free (Treiber) stack any thread pushes to and the owner takes whole; a chunk's
     * {@code pendingNext} is both its link and the claim that it is queued, so a push on a queued chunk costs one
     * volatile read.
     */
    static final class PendingChunks {
        private static final AtomicReferenceFieldUpdater<PendingChunks, Chunk> HEAD =
                AtomicReferenceFieldUpdater.newUpdater(PendingChunks.class, Chunk.class, "head");
        private static final AtomicReferenceFieldUpdater<Chunk, Chunk> NEXT =
                AtomicReferenceFieldUpdater.newUpdater(Chunk.class, Chunk.class, "pendingNext");
        /** Ends the stack, so a {@code null} link still means "not queued". */
        private static final Chunk END = new Chunk(null, null, false, 0) {
            @Override
            void releaseBytes(int offset, int length) {
                throw new IllegalStateException();
            }
        };

        private volatile Chunk head;

        void push(Chunk chunk) {
            if (chunk.pendingNext != null) {
                return;
            }
            // Claim: only the thread that moves the link off null owns the push.
            if (!NEXT.compareAndSet(chunk, null, END)) {
                return;
            }
            Chunk head;
            do {
                head = this.head;
                NEXT.lazySet(chunk, head == null ? END : head);
            } while (!HEAD.compareAndSet(this, head, chunk));
        }

        /** The first queued chunk, whose successors {@link #rearm} returns, or {@code null}. Owner only. */
        Chunk takeAll() {
            if (head == null) {
                return null;
            }
            return HEAD.getAndSet(this, null);
        }

        /**
         * Unlinks {@code chunk}, taken by {@link #takeAll}, and makes it queueable again; returns the next taken
         * chunk. Call it BEFORE processing the chunk, so a return landing mid-process queues it again. A full volatile
         * store, not a lazySet: the store half of a Dekker pair with the releaser's CAS-then-read of {@code
         * pendingNext}, or both sides could miss each other.
         */
        static Chunk rearm(Chunk chunk) {
            Chunk next = chunk.pendingNext;
            NEXT.set(chunk, null);
            return next == END ? null : next;
        }

        private void clear() {
            HEAD.lazySet(this, null);
        }
    }

    private static int threadIndex(Thread t) {
        int id = (int) t.getId();
        return id ^ (id >>> 16);
    }

    /**
     * The buffer objects a heap keeps for reuse: a stack its owner (the owner thread, or a stripe's lock holder)
     * pushes and pops, and a queue other threads return into, which only the owner takes from.
     */
    static final class BufferPool {
        /** The heap's owner thread; {@code null} for a stripe, whose owner is its lock holder. */
        private final Thread owner;
        private final AdaptiveByteBuf[] stack;
        private int top;
        private final Queue<AdaptiveByteBuf> returned;

        BufferPool(Thread owner, int capacity) {
            this.owner = owner;
            stack = new AdaptiveByteBuf[capacity];
            returned = PlatformDependent.newFixedMpscQueue(capacity);
        }

        AdaptiveByteBuf take() {
            AdaptiveByteBuf buf;
            int t = top;
            if (t != 0) {
                top = --t;
                buf = stack[t];
                stack[t] = null;
            } else {
                buf = takeReturnedOrNew();
            }
            buf.reset();
            return buf;
        }

        // out of line: once warm, the stack serves
        private AdaptiveByteBuf takeReturnedOrNew() {
            AdaptiveByteBuf buf = returned.poll();
            return buf != null ? buf : new AdaptiveByteBuf(this);
        }

        void keep(AdaptiveByteBuf buf) {
            int t = top;
            if (buf != null && t < stack.length) {
                stack[t] = buf;
                top = t + 1;
            }
        }

        void returnRemotely(AdaptiveByteBuf buf) {
            if (buf != null) {
                returned.offer(buf);
            }
        }

        /** Any thread, with no slot decision to share: the owner thread keeps {@code buf}, any other queues it. */
        void recycle(AdaptiveByteBuf buf) {
            if (Thread.currentThread() == owner) {
                keep(buf);
            } else {
                returnRemotely(buf);
            }
        }
    }

    /**
     * One size class of a heap: carves slots out of {@link SizeClassedChunk}s, allocating from {@link #current} and
     * keeping the others on {@link #reusable} (a free slot), {@link #full} (none when filed) or {@link #spare} (no
     * span, see {@link SizeClassedChunk}). {@link #full} is an ownership registry only, walked by the bounded probe in
     * {@link #allocateSlow}: a cross-thread return that cannot synchronise leaves a note ({@link PendingChunks})
     * instead.
     */
    static final class SizeClassMagazine {
        private static final int MAX_FULL_PROBE = 8;
        private static final int KEPT_EMPTY_MAX_CHUNKS = 4;
        private static final int MAX_CHUNK_COLOURS = 16;
        final Heap heap;

        private final int slotSize;
        final int chunkSize;
        final int slices;
        final int slots;
        /** The unused tail of the chunk, where {@code colourOffset} rotates a chunk's start. */
        private final int room;
        private int nextColour;

        private SizeClassedChunk current;
        final ChunkQueue reusable = new ChunkQueue();
        final ChunkQueue full = new ChunkQueue();
        final ChunkQueue spare = new ChunkQueue();

        private final int tickThreshold;
        private int allocCount;
        /** Ticks so far; with {@link #allocCount} it tells whether the class allocated since the last decay. */
        private int ticks;
        private int ticksAtDecay;
        private int allocCountAtDecay;

        SizeClassMagazine(Heap heap, int sizeClassIndex) {
            this.heap = heap;
            SizeClassTable table = heap.allocator.table;
            slotSize = SizeClassTable.SIZES[sizeClassIndex];
            slices = table.chunkSlices[sizeClassIndex];
            chunkSize = slices * heap.store.config.sliceSize;
            slots = table.slots[sizeClassIndex];
            room = table.room[sizeClassIndex];
            tickThreshold = (int) Math.min(Integer.MAX_VALUE, CHUNK_PURGE_INTERVAL * (chunkSize / slotSize));
        }

        /**
         * Counts one allocation; when the budget is spent, applies the heap's notes and counts for the heap's decay
         * clock: a class that keeps allocating from its current chunk takes no slow path. Call exactly once per
         * allocation, before it.
         */
        void tick() {
            if (++allocCount >= tickThreshold) {
                allocCount = 0;
                ticks++;
                heap.applyNotes();
                heap.recordAllocationsAndMaintain(tickThreshold);
            }
        }

        /**
         * A size class with no allocation since the previous decay gives up its current chunk and every empty chunk;
         * chunks with buffers out stay.
         */
        private void releaseChunksIfIdle() {
            int t = ticks;
            int allocs = allocCount;
            boolean idle = t == ticksAtDecay && allocs == allocCountAtDecay;
            ticksAtDecay = t;
            allocCountAtDecay = allocs;
            if (idle) {
                releaseEmptyChunks();
            }
        }

        /** The current chunk, if empty, and every empty chunk kept give their spans back. */
        private void releaseEmptyChunks() {
            if (current != null && current.allFree()) {
                retireCurrent();
            }
            heap.applyNotes();
            releaseFreeSpans();
        }

        boolean allocate(int size, int maxCapacity, AdaptiveByteBuf buf) {
            int startingCapacity = Math.min(slotSize, maxCapacity);
            SizeClassedChunk curr = current;
            if (curr != null) {
                boolean success = curr.takeSlot(buf, size, startingCapacity, maxCapacity);
                if (!success || !curr.hasFreeSlot()) {
                    // a slot returned after this files the chunk as reusable
                    retireCurrent();
                }
                if (success) {
                    return true;
                }
            }
            return allocateSlow(size, maxCapacity, buf, startingCapacity);
        }

        /**
         * The current chunk had no room: take one from {@link #reusable}, probe {@link #full} for one that regained a
         * slot, or claim a fresh span. The chunk that serves becomes {@link #current}, on no list.
         */
        private boolean allocateSlow(int size, int maxCapacity, AdaptiveByteBuf buf, int startingCapacity) {
            assert current == null;
            heap.applyNotes();
            SizeClassedChunk curr = (SizeClassedChunk) reusable.pollFront();
            if (curr != null) {
                cancelKeptEmptyReservation(curr);
            } else {
                SizeClassedChunk probed = (SizeClassedChunk) full.head;
                for (int visited = 0; curr == null && probed != null && visited < MAX_FULL_PROBE; visited++) {
                    SizeClassedChunk next = (SizeClassedChunk) probed.nextInQueue;
                    if (probed.hasFreeSlot()) {
                        full.remove(probed);
                        curr = probed;
                    }
                    probed = next;
                }
            }
            if (curr == null) {
                // a span served by a chunk object given up earlier (spare) or a new one, coloured round robin so slot
                // k of consecutive chunks does not share its offset in a page
                PageStore store = heap.store;
                long location = store.claimSpan(slices, heap);
                Segment segment = store.segment(location);
                int start = store.startSlice(location);
                try {
                    curr = (SizeClassedChunk) spare.pollFront();
                    if (curr == null) {
                        int colour = SizeClassTable.colourOffset(nextColour++, room, MAX_CHUNK_COLOURS);
                        curr = new SizeClassedChunk(this, colour);
                    }
                    curr.takeSpan(segment, start);
                } catch (Throwable t) {
                    segment.releaseSpan(start, slices);
                    throw t;
                }
            }

            current = curr;
            boolean success;
            try {
                int freeBytes = curr.freeBytes();
                assert freeBytes >= size : "the chunk handed out has no free slot";
                success = curr.takeSlot(buf, size, startingCapacity, maxCapacity);
                if (freeBytes > startingCapacity) {
                    curr = null;
                }
            } finally {
                if (curr != null) {
                    retireCurrent();
                }
            }
            return success;
        }

        /**
         * The current chunk is out of slots, or the magazine is stopping: file it by capacity as a release would
         * ({@link #slotReturned}).
         */
        private void retireCurrent() {
            SizeClassedChunk chunk = current;
            current = null;
            boolean hasCapacity = chunk.hasFreeSlot();
            if (hasCapacity) {
                reusable.pushFront(chunk);
            } else {
                full.pushFront(chunk);
            }
            if (hasCapacity && chunk.allFree() && !keepEmpty(chunk)) {
                releaseSpan(chunk);
            }
        }

        /**
         * A release or an applied note gave {@code chunk} a slot: FULL → REUSABLE, or its span back if all free
         * beyond the heap's kept bytes. Caller holds the stripe lock or is the owner thread.
         */
        void slotReturned(SizeClassedChunk chunk) {
            ChunkQueue queue = chunk.queue;
            if (queue == full) {
                // A note may be stale; a return by the owner or under the lock has just pushed the slot.
                if (!chunk.hasFreeSlot()) {
                    return;
                }
                full.remove(chunk);
                reusable.pushBack(chunk);
            } else if (queue != reusable) {
                // Spare, or on no queue: not ours to move, or the current chunk, filed by capacity when it retires.
                return;
            }
            // its note may come after an owner release or a retire counted it
            if (chunk.allFree() && !chunk.keptEmpty && !keepEmpty(chunk)) {
                releaseSpan(chunk);
            }
        }

        private boolean keepEmpty(SizeClassedChunk chunk) {
            assert chunk.queue == reusable && chunk.allFree() && !chunk.keptEmpty;
            if (full.size + reusable.size > KEPT_EMPTY_MAX_CHUNKS || !heap.tryReserveKeptEmpty(chunkSize)) {
                return false;
            }
            chunk.keptEmpty = true;
            return true;
        }

        private void cancelKeptEmptyReservation(SizeClassedChunk chunk) {
            if (chunk.keptEmpty) {
                chunk.keptEmpty = false;
                heap.cancelKeptEmptyReservation(chunkSize);
            }
        }

        /** {@code chunk}, empty and on {@link #reusable}, gives its span back to the store and waits spare. */
        private void releaseSpan(SizeClassedChunk chunk) {
            cancelKeptEmptyReservation(chunk);
            reusable.remove(chunk);
            chunk.releaseSpan();
            spare.pushFront(chunk);
        }

        private void releaseFreeSpans() {
            SizeClassedChunk cur = (SizeClassedChunk) reusable.head;
            while (cur != null) {
                SizeClassedChunk next = (SizeClassedChunk) cur.nextInQueue;
                if (cur.allFree()) {
                    releaseSpan(cur);
                }
                cur = next;
            }
        }

        /**
         * The heap is gone: every queued chunk gives its span back, or is abandoned to the purger until its buffers are
         * back ({@link SizeClassedChunk#releaseOrAbandon}).
         */
        private void close() {
            if (current != null) {
                retireCurrent();
            }
            releaseAll(full);
            releaseAll(reusable);
        }

        private void releaseAll(ChunkQueue queue) {
            Chunk cur;
            while ((cur = queue.pollFront()) != null) {
                SizeClassedChunk chunk = (SizeClassedChunk) cur;
                cancelKeptEmptyReservation(chunk);
                chunk.releaseOrAbandon();
            }
        }
    }

    abstract static class Chunk {
        /** The {@link ChunkQueue} this chunk is filed on, or {@code null}: the current chunk, or one just polled. */
        ChunkQueue queue;
        Chunk prevInQueue;
        Chunk nextInQueue;
        /** Link in its heap's {@link PendingChunks}; {@code null}: not queued (see there). */
        volatile Chunk pendingNext;
        /** Final but for a size-class chunk, which has one per incarnation (see {@code SizeClassedChunk#takeSpan}). */
        AbstractByteBuf delegate;
        /** The address of {@link #delegate}'s first byte, 0 when it has none (a heap root); kept with it. */
        long delegateAddress;
        final AdaptivePoolingAllocator allocator;
        final int capacity;
        /** For the JFR events. */
        final boolean pooled;

        Chunk(AbstractByteBuf delegate, AdaptivePoolingAllocator allocator, boolean pooled) {
            this(delegate, allocator, pooled, delegate.capacity());
        }

        /** {@code capacity}: the bytes of {@code delegate} handed out; all of them unless it is a span. */
        Chunk(AbstractByteBuf delegate, AdaptivePoolingAllocator allocator, boolean pooled, int capacity) {
            this.delegate = delegate;
            delegateAddress = delegate != null ? Roots.address(delegate) : 0L;
            this.pooled = pooled;
            this.capacity = capacity;
            this.allocator = allocator;
        }

        abstract void releaseBytes(int offset, int length);

        /** {@link #releaseBytes}, and {@code buf} goes back to its pool. */
        void release(int startIndex, int size, AdaptiveByteBuf buf) {
            releaseBytes(startIndex, size);
            BufferPool pool = buf.pool;
            if (pool != null) {
                pool.recycle(buf);
            }
        }

        /** For the JFR events. */
        boolean isThreadLocal() {
            return false;
        }
    }

    /**
     * The free slots of a {@link SizeClassedChunk}'s span, tracked in side arrays, never through the slots' memory:
     * <ul>
     *   <li>{@link #freeOffsets}: a stack of the offsets released by the owner thread, or under the stripe lock;
     *       {@link #freeCount} is its size;</li>
     *   <li>{@link #untouched}: the index of the first slot never handed out, taken in order;</li>
     *   <li>{@link #remoteFreeList}: the slots released by any other thread, linked by index through
     *       {@link #remoteNext}, as one {@code long} holding their count above the first index. A releaser writes its
     *       link, then publishes the new first and count with one CAS; the owner takes the whole list with one
     *       {@code getAndSet} when the stack and {@link #untouched} run out. Only pushes race, and the list is only
     *       taken whole, so a push that raced a take and rebuild to the same word is harmless: the slot at that index
     *       is the first of the list that hangs from it now, and the count is that list's.</li>
     * </ul>
     * Any thread may call {@link #pushRemote}; every other method is the owner's: the owner thread, the stripe lock
     * holder, or, once the chunk is abandoned, the purger. {@link #allFree} is exact because a remote slot counts only
     * once its CAS has succeeded, its link stored before.
     */
    static final class SlotFreeList {
        /** Ends the remote list in {@link #remoteNext}; fits a {@code short} like every slot index. */
        private static final short END = -1;
        /** {@link #take}'s answer when no slot is free; no slot has a negative offset. */
        static final int NO_SLOT = -1;
        /** No chunk has more slots than a {@code short} indexes ({@link #remoteNext}). */
        static final int MAX_SLOTS = Short.MAX_VALUE + 1;
        private static final long REMOTE_EMPTY = remoteWord(0, END);
        private static final AtomicLongFieldUpdater<SlotFreeList> REMOTE_FREE_LIST =
                AtomicLongFieldUpdater.newUpdater(SlotFreeList.class, "remoteFreeList");
        private final int slots;
        private final int slotSize;
        /**
         * Offsets released on the owner's side, the first {@link #freeCount} entries. The free slots' own memory is
         * never touched, so a write after release cannot break the list.
         */
        private final int[] freeOffsets;
        /**
         * Per slot, the next on the remote list or {@link #END}; meaningful for slots on it only. Written by the
         * releaser before its CAS publishes the slot, read by the owner after taking the list.
         */
        private final short[] remoteNext;
        /** {@link #indexReciprocal} of {@link #slotSize}: an offset becomes an index without a division. */
        private final long indexRecip;
        // Per span, set by reset.
        /** Offset of the first slot: the span's start in the segment plus the chunk's colour. */
        private int base;
        private int freeCount;
        /** Index of the first slot never handed out; they are taken in order up to {@link #slots}. */
        private int untouched;
        /**
         * Slots released by other threads: count in the high half, first index in the low ({@link #remoteWord}).
         * Invariant: {@code freeCount + remoteCount + out == untouched}, {@code out} being the slots in use.
         */
        private volatile long remoteFreeList;

        SlotFreeList(int slots, int slotSize) {
            assert slots <= MAX_SLOTS : slots;
            this.slots = slots;
            this.slotSize = slotSize;
            freeOffsets = new int[slots];
            remoteNext = new short[slots];
            indexRecip = indexReciprocal(slotSize);
        }

        /**
         * {@code ceil(2^40 / slotSize)}: for {@code d = i * slotSize}, {@code d * indexReciprocal(slotSize) >>> 40}
         * is {@code i} plus {@code i * e / 2^40}, with {@code e < slotSize}, so exactly {@code i} while
         * {@code d < 2^40}, and the product stays below {@code 2^63} while {@code i < 2^23}.
         */
        static long indexReciprocal(int slotSize) {
            return ((1L << 40) + slotSize - 1) / slotSize;
        }

        static int index(int distance, long indexRecip) {
            return (int) ((long) distance * indexRecip >>> 40);
        }

        private int index(int offset) {
            return index(offset - base, indexRecip);
        }

        private int offset(int index) {
            return base + index * slotSize;
        }

        private static int remoteHead(long word) {
            return (int) word;
        }

        private static int remoteCount(long word) {
            return (int) (word >>> 32);
        }

        private static long remoteWord(int count, int head) {
            return (long) count << 32 | head & 0xFFFFFFFFL;
        }

        /** Owner: a new span whose first slot is at {@code base}, every slot free and none handed out. */
        void reset(int base) {
            this.base = base;
            untouched = 0;
            freeCount = 0;
            remoteFreeList = REMOTE_EMPTY;
        }

        /** Owner: the stack first, then the untouched slots. */
        int take() {
            int n = freeCount;
            if (n > 0) {
                freeCount = n - 1;
                return freeOffsets[n - 1];
            }
            int i = untouched;
            if (i < slots) {
                untouched = i + 1;
                return offset(i);
            }
            return takeRemote();
        }

        /**
         * Owner, with the stack and the untouched slots run out: takes every slot other threads released, hands out
         * the first and stacks the rest. The walk is bounded by the count in the word, whatever the links say.
         */
        private int takeRemote() {
            if (remoteFreeList == REMOTE_EMPTY) {
                return NO_SLOT;
            }
            assert freeCount == 0 && untouched == slots;
            long taken = REMOTE_FREE_LIST.getAndSet(this, REMOTE_EMPTY);
            int index = remoteHead(taken);
            int left = remoteCount(taken) - 1;
            freeCount = left;
            while (left > 0) {
                index = remoteNext[index];
                freeOffsets[--left] = offset(index);
            }
            assert remoteNext[index] == END : "remote list longer than its count";
            return offset(remoteHead(taken));
        }

        /** Owner, or under the stripe lock. */
        void pushLocal(int offset) {
            int n = freeCount;
            freeOffsets[n] = offset;
            freeCount = n + 1;
        }

        /** Any thread. */
        void pushRemote(int offset) {
            int index = index(offset);
            long current;
            long pushed;
            do {
                current = remoteFreeList;
                remoteNext[index] = (short) remoteHead(current);
                pushed = remoteWord(remoteCount(current) + 1, index);
            } while (!REMOTE_FREE_LIST.compareAndSet(this, current, pushed));
        }

        private int localFree() {
            return freeCount + slots - untouched;
        }

        /** The owner's side first, the remote word only when that side is out. */
        boolean hasFreeSlot() {
            return localFree() > 0 || remoteFreeList != REMOTE_EMPTY;
        }

        boolean allFree() {
            return freeCount + remoteCount(remoteFreeList) == untouched;
        }

        /** The free slots, both sides, in bytes; the tail below one slot never counts. */
        int freeBytes() {
            return (localFree() + remoteCount(remoteFreeList)) * slotSize;
        }
    }

    /**
     * A chunk cut into fixed slots of one size class, a span of its segment from slice {@link #spanStart}, with its
     * free slots kept by a {@link SlotFreeList}. A chunk object outlives its span: {@link #takeSpan} serves it again
     * with the same colour and free list.
     * <p>
     * One owner: only the owner thread, the stripe lock holder, or, once abandoned, the purger touches a field other
     * than {@code pendingNext} (which any releaser may note), or calls the free list but for
     * {@link SlotFreeList#pushRemote}.
     * <p>
     * States: the queue this chunk is on is the only truth; {@code queue == null} is CURRENT (or, with
     * {@code ownerThread == null} and no span, ABANDONED). NOTED ({@code pendingNext != null}) is orthogonal, owned by
     * {@link PendingChunks} alone.
     * <pre>
     *            allocateSlow (takeSpan)       takeSlot() fails: retireCurrent()
     *   SPARE ───────────────────────► CURRENT ──────────────────────────► FULL ──┐
     *  (no span)  ▲                       ▲   ▲                            │      │ slotReturned(): a release
     *             │ releaseSpan(): all    │   │ pollFront()                │      │ (owner / applied note) gave
     *             │ free, beyond the kept │   │ probe (hasFreeSlot)        ▼      │ a slot back
     *             └────────────────────── │ ──┴───────────────────────── REUSABLE ◄┘
     *                                     │ retireCurrent() with a free slot   │
     *   heap dies (magazine.close): CURRENT/REUSABLE/FULL ──┬─ allFree ─► span back, object dropped
     *                                                       └─ else ─► ABANDONED (ownerThread = null; abandon)
     *   ABANDONED ── purger: tryReleaseAbandonedSpan ─► span back, object dropped
     * </pre>
     */
    static class SizeClassedChunk extends Chunk {
        /** How far into each span the slots start: 64-byte steps, one per chunk object. */
        private final int colour;
        private final SlotFreeList freeList;
        /** {@code null} on a stripe, and once abandoned: see {@link #releaseOrAbandon}. */
        private Thread ownerThread;
        /** Counted in the heap's kept empty bytes: empty and on the reusable queue. Written by the magazine only. */
        private boolean keptEmpty;
        /** Link of the allocator's abandoned-chunk stack: written by {@link #abandon} and the purger's walk. */
        private SizeClassedChunk nextAbandoned;
        final SizeClassMagazine magazine;
        /** The segment this chunk is a span of, from slice {@link #spanStart}; {@code null} before its first span. */
        Segment segment;
        int spanStart;

        SizeClassedChunk(SizeClassMagazine magazine, int colour) {
            super(null, magazine.heap.allocator, true, magazine.chunkSize - colour);
            this.colour = colour;
            freeList = new SlotFreeList(magazine.slots, magazine.slotSize);
            ownerThread = magazine.heap.owner;
            this.magazine = magazine;
        }

        /**
         * Owner: this object becomes the chunk of the span of {@code segment} from slice {@code spanStart}, every slot
         * free.
         */
        void takeSpan(Segment segment, int spanStart) {
            this.segment = segment;
            this.spanStart = spanStart;
            // the region's own buffer: no buffer object per chunk
            delegate = segment.buffer;
            delegateAddress = segment.rootAddress;
            freeList.reset(segment.base + spanStart * segment.sliceSize + colour);
        }

        /** True when this chunk, read from {@link AdaptiveByteBuf#init}, has an owner thread. */
        @Override
        boolean isThreadLocal() {
            return ownerThread != null;
        }

        boolean takeSlot(AdaptiveByteBuf buf, int size, int startingCapacity, int maxCapacity) {
            final int offset = freeList.take();
            if (offset == SlotFreeList.NO_SLOT) {
                return false;
            }
            try {
                buf.init(delegate, this, offset, size, startingCapacity, maxCapacity);
            } catch (Throwable t) {
                rollbackSlot(offset);
                throw t;
            }
            return true;
        }

        void pushRemoteFree(int offset) {
            freeList.pushRemote(offset);
        }

        boolean hasFreeSlot() {
            return freeList.hasFreeSlot();
        }

        boolean allFree() {
            return freeList.allFree();
        }

        int freeBytes() {
            return freeList.freeBytes();
        }

        private void rollbackSlot(int startIndex) {
            if (ownerThread != null && Thread.currentThread() == ownerThread) {
                freeList.pushLocal(startIndex);
            } else {
                pushRemoteFree(startIndex);
            }
        }

        @Override
        void releaseBytes(int offset, int length) {
            release(offset, length, null);
        }

        /**
         * The slot, and the buffer object back to the heap's pool in the same owner decision; {@code buf} is
         * {@code null} when a reallocation gives the slot up and keeps the object.
         */
        @Override
        void release(int offset, int size, AdaptiveByteBuf buf) {
            assert buf == null || buf.pool == magazine.heap.pool;
            if (ownerThread != null && Thread.currentThread() == ownerThread) {
                releaseSlotExclusive(offset);
                if (buf != null) {
                    buf.pool.keep(buf);
                }
                return;
            }
            magazine.heap.releaseFromNonOwner(this, offset, buf);
        }

        /** Owner side: the slot goes on the local list and a filed chunk is refiled. */
        private void releaseSlotExclusive(int offset) {
            freeList.pushLocal(offset);
            // neither a chunk out of the magazine's lists nor its current chunk is moved by a slot return: the current
            // chunk consumes its own returned slots
            if (queue != null) {
                magazine.slotReturned(this);
            }
        }

        /** Owner, with every slot back: the span goes back to its segment, by CAS. */
        void releaseSpan() {
            assert allFree();
            segment.releaseSpan(spanStart, magazine.slices);
        }

        /**
         * Owner, as its heap dies: the span goes back now if every slot is back; else the chunk is abandoned and the
         * store's purger becomes owner ({@link Heap#tryReleaseAbandonedSpan}); every release takes the CAS path.
         */
        private void releaseOrAbandon() {
            if (allFree()) {
                releaseSpan();
                return;
            }
            ownerThread = null;
            allocator.abandon(this);
        }
    }

    /**
     * One buffer that owns its memory, freed with it: whole segments of a region for a buffer above a segment ({@link
     * PageStore#claimSegments}), else an allocation of its own from the {@link MemorySource}.
     */
    private static final class OneShotChunk extends Chunk {
        /** The region of the {@link #segmentCount} segments from {@link #firstSegment} this buffer holds, or null. */
        private final Region region;
        private final int firstSegment;
        private final int segmentCount;
        /** Where those segments start in {@code delegate}, the region's buffer; 0 for an allocation of its own. */
        final int base;

        OneShotChunk(AbstractByteBuf delegate, AdaptivePoolingAllocator allocator, Region region, int firstSegment,
                     int segmentCount) {
            super(delegate, allocator, false,
                    region != null ? segmentCount * region.store.config.segmentSize : delegate.capacity());
            this.region = region;
            this.firstSegment = firstSegment;
            this.segmentCount = segmentCount;
            base = region != null ? firstSegment * region.store.config.segmentSize : 0;
        }

        /**
         * Any thread, once: the region frees the segments (and may purge them first), or the allocation is freed.
         */
        @Override
        void releaseBytes(int offset, int length) {
            if (region != null) {
                region.releaseSegments(firstSegment, segmentCount);
            } else {
                allocator.memoryReleased(delegateAddress, capacity, delegate.isDirect(), false);
                delegate.release();
            }
        }

        @Override
        public String toString() {
            return "OneShotChunk[capacity: " + capacity + ']';
        }
    }
}
