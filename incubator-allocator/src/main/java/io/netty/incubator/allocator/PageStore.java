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
import io.netty.incubator.allocator.AdaptivePoolingAllocator.Heap;
import io.netty.incubator.allocator.AdaptivePoolingAllocator.SizeClassedChunk;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.OutOfDirectMemoryError;
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The memory shared by every heap of one {@link AdaptivePoolingAllocator}. The units, largest first, by code name:
 * <pre>
 * region    {@link Region}             memory mapped or allocated whole, cut into segments
 *  segment  {@link Segment}            up to 64 slices, one bit per slice in {@link Segment#free}
 *   slice                              what is claimed and freed; {@link PageStoreConfig#sliceSize} bytes
 *    span                              consecutive slices within one segment, claimed and freed together
 *   size-class chunk                   a span cut into slots of one size class ({@link SizeClassedChunk})
 *    slot                              a buffer position in a size-class chunk
 * chunk     {@link AdaptivePoolingAllocator.Chunk}  a size-class chunk, a segment's large spans, or one buffer's memory
 * heap      {@link AdaptivePoolingAllocator.Heap}  a thread-local heap, or a stripe under a lock: the chunks and
 *                                      spans one thread, or one lock holder, allocates from
 * run       consecutive units or bits: of segments, or of the set bits of a bitmap
 * location  a segment id and a slice index in that segment in one long: where a span or run of segments starts
 * </pre>
 * No heap owns a segment: any thread takes a span with one CAS on its bitmap ({@link #claimSpan}) and gives it back
 * with one ({@link Segment#releaseSpan}); a segment's free spans need not have equal lengths.
 * <p>
 * There is no purge thread: a freed span arms the purge ({@link #armPurge}); once the delay passed, the next
 * allocation that looks runs one pass as the only purger ({@link #purgeIfDue}). Exceptions: a released run of
 * {@code PURGE_ON_RELEASE_BYTES} or more is purged by its release ({@link Region#releaseSegments}), and a charge the
 * direct memory limit refuses purges everything free at once ({@link #reclaim}).
 */
final class PageStore {
    private static final InternalLogger logger = InternalLoggerFactory.getInstance(PageStore.class);
    private static final AtomicIntegerFieldUpdater<PageStore> PURGING =
            AtomicIntegerFieldUpdater.newUpdater(PageStore.class, "purging");
    private static final AtomicIntegerFieldUpdater<PageStore> ARMED =
            AtomicIntegerFieldUpdater.newUpdater(PageStore.class, "armed");
    private static final AtomicLongFieldUpdater<PageStore> PURGE_FAILURES =
            AtomicLongFieldUpdater.newUpdater(PageStore.class, "purgeFailures");
    private static final Region[] NO_REGIONS = new Region[0];
    static final int NO_GROUP = -2;
    /** Bytes one purge pass gives back before it stops; the next pass resumes at {@link #nextRegion}. */
    private static final long PURGE_BYTES = 64L << 20;

    final AdaptivePoolingAllocator allocator;
    final PageStoreConfig config;
    /** The page kinds ({@link SizeClassTable#pageKinds}), smallest first; a span starts at a multiple of its length. */
    private final int[] kinds;
    /** The kinds shorter than the segment: a partly used segment can have a free group of these, and no other. */
    private final int holeKinds;
    private final long allFree;
    private final int segmentSlices;
    /** Per kind, a bit at every multiple of its length that starts a group of it inside the segment. */
    private final long[] kindBase;
    private final int[] ratio;
    /**
     * Per span length, where a span of it may start: at multiples of its kind; of the second kind when it is longer
     * than that and no kind; anywhere ({@code -1}) when it is shorter.
     */
    private final long[] startsOf;
    /**
     * Per span length, the first map a claim reads; {@link #holeKinds} for a whole segment, which only an empty one
     * serves.
     */
    private final byte[] firstMap;
    /** Per span length, the first kind longer than it. */
    private final byte[] longerFrom;
    private final byte[] kindOf;
    private final int kind1;
    private final int kind2;
    private final long groupBase1;
    private final long groupMask1;
    private final long groupBase2;
    private final long groupMask2;
    /** Index of the empty segments' bitmap in {@link #maps}, after one per kind shorter than the segment. */
    private final int emptyMap;
    /**
     * With mapped regions, the index of the first of {@link #holeKinds} + 1 bitmaps in {@link #maps} that mirror the
     * kinds' bitmaps over the view {@code free & committed} (see {@link #viewBits}); -1 otherwise. Maintained from
     * the view read after each CAS of a segment's free slices, the purger's too ({@link #updateView}).
     */
    private final int committedBase;
    private final int mapCount;
    /** A segment's id, its bit in each {@link #maps}: the region's index shifted by this, or'ed with its own index. */
    final int idShift;
    /**
     * Per kind shorter than the segment, a bitmap over segment ids: bit {@code id} set when the segment is partly used
     * and has a free group of exactly that kind (see {@link #mapBits}); then the empty segments' bitmap, then the
     * {@link #committedBase} ones. Hints only, the truth is {@link Segment#free}: a CAS updates the bits it changed
     * (the view's are set to the level {@link #updateView} reads), and a claim that finds a bit wrong clears it ({@link
     * #unmark}). Replaced by a longer copy under {@link #lock} ({@link #growMaps}); read without it.
     */
    private volatile AtomicLongArray maps;
    private final MemorySource memory;
    /** {@code null} if mapping is unavailable or given up: regions are then one segment each from {@link #memory}. */
    private volatile MmapRegionSource mmap;
    /** The segments of the next region, and its alignment: 1 and 0 once {@link #mmap} failed and was given up. */
    private volatile int regionSegments;
    private int regionAlignment;
    /** Replaced under {@link #lock} (longer, or a given-back place retaken); read without it by every claim. */
    volatile Region[] regions = NO_REGIONS;
    /**
     * Taken only to add a region ({@link #addRegion}), give one back whole ({@link #releaseIdleRegion}) and {@link
     * #close}. Claims that found no room wait on it: the first maps a region, the others find {@link #regions}
     * changed.
     */
    private final ReentrantLock lock = new ReentrantLock();
    /** Under {@link #lock}. */
    private boolean closed;
    private volatile int purging;
    /** When the last pass started: written by the purger, read by every {@link #isDue}. */
    private volatile long lastPurgeNanos;
    private final Ticker ticker;
    /** 1 once a span was freed since the purger disarmed; written only by the release that finds it 0. */
    private volatile int armed;
    /** When {@link #armed} was set: the purge delay counts from here. */
    private volatile long armedAt;
    private volatile long purgeFailures;
    /** Purger only: whether this pass left slices or a region short of the delay, and their longest wait. */
    private boolean skipped;
    private long longestWait;
    /** Where the next pass starts: a region's index in {@link #regions}, and a segment in it. */
    private int nextRegion;
    private int nextSegment;

    /** {@code mmap} {@code null}: one-segment regions from {@code memory}. */
    PageStore(AdaptivePoolingAllocator allocator, PageStoreConfig config, MemorySource memory,
              MmapRegionSource mmap, Ticker ticker) {
        if (mmap != null && config.regionSize == 0) {
            throw new IllegalArgumentException("a page store needs regions: " + config.regionSize + ", " + mmap);
        }
        if (mmap == null) {
            if (config.mallocRegionSize <= 0) {
                throw new IllegalArgumentException(
                        "a page store needs positive mallocRegionSize: " + config.mallocRegionSize);
            }
            config = config.withMallocRegions();
        }
        this.allocator = allocator;
        this.config = config;
        this.memory = memory;
        this.ticker = ticker;
        lastPurgeNanos = nanoTime();
        int perSegment = config.slicesPerSegment();
        int[] kinds = allocator.table.pageKinds;
        this.kinds = kinds;
        segmentSlices = perSegment;
        allFree = perSegment == Long.SIZE ? -1L : (1L << perSegment) - 1;
        int shorter = 0;
        while (shorter < kinds.length && kinds[shorter] < perSegment) {
            shorter++;
        }
        holeKinds = shorter;
        emptyMap = holeKinds;
        committedBase = mmap != null ? emptyMap + 1 : -1;
        mapCount = emptyMap + 1 + (mmap != null ? holeKinds + 1 : 0);
        kindBase = new long[kinds.length];
        ratio = new int[kinds.length];
        for (int k = 0; k < kinds.length; k++) {
            for (int s = 0; s + kinds[k] <= perSegment; s += kinds[k]) {
                kindBase[k] |= 1L << s;
            }
            ratio[k] = k == 0 ? 1 : kinds[k] / kinds[k - 1];
        }
        startsOf = new long[perSegment + 1];
        firstMap = new byte[perSegment + 1];
        longerFrom = new byte[perSegment + 1];
        kindOf = new byte[perSegment + 1];
        Arrays.fill(kindOf, (byte) -1);
        for (int k = 0; k < kinds.length; k++) {
            kindOf[kinds[k]] = (byte) k;
        }
        long b1 = 0;
        long m1 = 0;
        long b2 = 0;
        long m2 = 0;
        if (holeKinds >= 2) {
            b1 = kindBase[1];
            m1 = (1L << kinds[1]) - 1;
        }
        if (holeKinds >= 3) {
            b2 = kindBase[2];
            m2 = (1L << kinds[2]) - 1;
        }
        kind1 = holeKinds >= 2 ? kinds[1] : 1;
        kind2 = holeKinds >= 3 ? kinds[2] : 1;
        groupBase1 = b1;
        groupMask1 = m1;
        groupBase2 = b2;
        groupMask2 = m2;
        for (int n = 1; n <= perSegment; n++) {
            int own = Arrays.binarySearch(kinds, n);
            int map = own >= 0 ? own : kinds.length > 1 && n > kinds[1] ? 1 : 0;
            startsOf[n] = map == 0 && own < 0 ? -1L : kindBase[map];
            firstMap[n] = (byte) (n == perSegment ? holeKinds : Math.min(map, holeKinds));
            int longer = 0;
            while (longer < kinds.length && kinds[longer] <= n) {
                longer++;
            }
            longerFrom[n] = (byte) longer;
        }
        idShift = Integer.SIZE - Integer.numberOfLeadingZeros(config.segmentsPerRegion() - 1);
        maps = new AtomicLongArray(mapCount);
        this.mmap = mmap;
        regionSegments = config.segmentsPerRegion();
        regionAlignment = config.regionAlignment;
        if (PlatformDependent.isJfrEnabled()) {
            PageStoreJfr.add(this);
        }
    }

    boolean hasMappedRegions() {
        return mmap != null;
    }

    long nanoTime() {
        return ticker.nanoTime();
    }

    /**
     * Under {@link #lock}: adds a region unless one was added since {@code seen} was read (then -1: claim in that
     * one), and claims the caller's span or segments in it before publishing it, else the purger could give it back
     * first.
     */
    private long addRegion(Region[] seen, boolean threadLocal, int slices, int segmentCount) {
        if (PlatformDependent.isJfrEnabled()) {
            PageStoreJfr.poll();
        }
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("closed");
            }
            if (regions != seen) {
                return -1;
            }
            MmapRegionSource mmap = this.mmap;
            int regionSegmentCount = regionSegments;
            int size = regionSegmentCount * config.segmentSize;
            int index = freePlace(seen);
            AbstractByteBuf buffer;
            AbstractPageStoreEvent event = PageStoreEvents.beginMap();
            try {
                buffer = mmap != null ? mmap.allocateRegion(size, regionAlignment) : memory.allocate(size, size);
            } catch (Error | RuntimeException e) {
                PageStoreEvents.end(event, 0, size, index, e);
                if (!(e instanceof NativeCallException) || mmap == null || config.mallocRegionSize <= 0
                        || config.regionSize == config.mallocRegionSize) {
                    // not mmap(2) refusing, or nothing smaller to fall back to: fail, keep the regions
                    throw e;
                }
                this.mmap = null;
                regionSegments = 1;
                regionAlignment = 0;
                logger.warn("Cannot map a region of {} bytes: regions are one segment each from now on.", size, e);
                return -1;
            }
            assert buffer.capacity() == size;
            PageStoreEvents.end(event, Roots.address(buffer), size, index, null);
            return publish(seen, index, threadLocal, slices, segmentCount, buffer, mmap, regionSegmentCount);
        } finally {
            lock.unlock();
        }
    }

    /** Under {@link #lock}: the lowest place given back, else the end. */
    private static int freePlace(Region[] seen) {
        int index = 0;
        while (index < seen.length && !seen[index].released) {
            index++;
        }
        return index;
    }

    /**
     * Under {@link #lock}: makes {@code buffer} a region, claims the caller's span or segments in it and publishes it
     * at {@code index}; gives {@code buffer} back if any step throws.
     */
    private long publish(Region[] seen, int index, boolean threadLocal, int slices, int segmentCount,
                         AbstractByteBuf buffer, MmapRegionSource mmap, int regionSegmentCount) {
        Region region = null;
        boolean published = false;
        try {
            // a one-segment region has memory behind all of it, free since now; counted now, a later throw un-counts it
            region = new Region(this, buffer, mmap, regionSegmentCount, config, mmap == null, nanoTime(), index);
            region.reportInitialCommit(threadLocal);
            // a given-back place is retaken: nothing claims in a released region
            Region[] grown = index < seen.length ? seen.clone() : Arrays.copyOf(seen, seen.length + 1);
            growMaps(index);
            int first;
            if (segmentCount != 0) {
                first = region.claimSegments(segmentCount);
            } else {
                Segment segment = region.segments[0];
                first = segment.claimFirstUnpublished(slices) ? 0 : -1;
            }
            grown[index] = region;
            regions = grown;
            published = true;
            for (Segment segment : region.segments) {
                int id = segment.id;
                for (int bits = mapBits(segment.free); bits != 0; bits &= bits - 1) {
                    mark(Integer.numberOfTrailingZeros(bits), id);
                }
                if (committedBase >= 0) {
                    for (int bits = viewBits(segment.free & segment.committed); bits != 0; bits &= bits - 1) {
                        mark(committedBase + Integer.numberOfTrailingZeros(bits), id);
                    }
                }
            }
            if (!region.mapped) {
                // its free slices have memory behind them: the purger may give the region back once idle
                armPurge(nanoTime());
            }
            return first < 0 ? -1 : encodeLocation(index << idShift | first, 0);
        } finally {
            if (!published) {
                // a throw before the region was reachable: nothing else would give it back
                if (region != null) {
                    region.releaseMemory();
                } else {
                    buffer.release();
                }
            }
        }
    }

    /**
     * Any thread, no lock: claims {@code slices} consecutive free slices of one segment: the smallest free group that
     * fits, in the lowest segment that has one, before a longer group is cut; then an empty segment; then a new region.
     * So the highest segments drain and their regions go back. With mapped regions that order is tried first over the
     * committed slices. Returns its location ({@link #encodeLocation}); give it back with {@link Segment#releaseSpan}.
     * If the direct memory limit refuses the charge, {@link #reclaim} gives back the empty chunks of {@code heap},
     * whose lock the caller holds or which it owns.
     */
    long claimSpan(int slices, Heap heap) {
        boolean threadLocal = heap.owner != null;
        try {
            return claimSpanOnce(slices, threadLocal);
        } catch (OutOfMemoryError e) {
            if (!reclaimCanServe(e, mmap != null)) {
                throw e;
            }
            reclaim(heap);
            return claimSpanOnce(slices, threadLocal);
        }
    }

    private long claimSpanOnce(int slices, boolean threadLocal) {
        int first = firstMap[slices];
        for (;;) {
            Region[] regions = this.regions;
            long location = -1;
            if (committedBase >= 0) {
                // the same order over the committed slices only, which cost nothing now
                int last = slices == segmentSlices ? holeKinds : holeKinds - 1;
                for (int map = first; map <= last && location < 0; map++) {
                    location = claimFit(regions, map, slices, true);
                }
            }
            for (int map = first; map < holeKinds && location < 0; map++) {
                location = claimFit(regions, map, slices, false);
            }
            if (location < 0) {
                location = claimEmpty(regions, slices);
            }
            if (location < 0) {
                location = addRegion(regions, threadLocal, slices, 0);
            }
            if (location >= 0) {
                segment(location).commitSpan(startSlice(location), slices, threadLocal, allocator);
                return location;
            }
        }
    }

    /**
     * A span of {@code n} slices in the lowest segment whose bit in {@code map} is set and which still has a free group
     * of that kind, or -1. A segment whose bit is wrong loses it; one that has the group but no room for this span (a
     * span of no kind) keeps it. With {@code committedOnly} the bitmaps of the view {@code free & committed} are read,
     * and {@code map} may be {@link #holeKinds} (the empty committed segments, for a span of the whole segment).
     */
    private long claimFit(Region[] regions, int map, int n, boolean committedOnly) {
        AtomicLongArray maps = this.maps;
        int words = wordsPerMap(maps);
        int index = committedOnly ? committedBase + map : map;
        int base = index * words;
        for (int w = 0; w < words; w++) {
            for (long bits = maps.get(base + w); bits != 0; bits &= bits - 1) {
                int id = w << 6 | Long.numberOfTrailingZeros(bits);
                Segment segment = segmentWithId(regions, id);
                if (segment == null) {
                    // published in the maps but not yet in the regions this claim read
                    continue;
                }
                int start = segment.claimSpan(n, committedOnly, map);
                if (start >= 0) {
                    return encodeLocation(segment.id, start);
                }
                if (start == NO_GROUP) {
                    if (committedOnly) {
                        unmarkView(map, id);
                    } else {
                        unmark(map, id);
                    }
                }
            }
        }
        return -1;
    }

    private long claimEmpty(Region[] regions, int n) {
        AtomicLongArray maps = this.maps;
        int words = wordsPerMap(maps);
        int base = emptyMap * words;
        for (int w = 0; w < words; w++) {
            for (long bits = maps.get(base + w); bits != 0; bits &= bits - 1) {
                int id = w << 6 | Long.numberOfTrailingZeros(bits);
                Segment segment = segmentWithId(regions, id);
                if (segment == null) {
                    continue;
                }
                if (segment.claimSpanIfEmpty(n)) {
                    return encodeLocation(segment.id, 0);
                }
                unmark(emptyMap, id);
            }
        }
        return -1;
    }

    /**
     * Bit {@code k} set when a segment with {@code free} free slices has a free group of exactly kind {@code k}: a
     * wholly free aligned group of kind {@code k} that no wholly free group of the next kind contains (for kind 0, a
     * free slice outside the wholly free groups of the second kind); for the last kind, a wholly free group. Bit
     * {@link #emptyMap} when the segment is empty, and then no other.
     */
    private int mapBits(long free) {
        if (free == allFree) {
            return 1 << emptyMap;
        }
        long in1 = in1Of(free);
        int bits = bitsOf(free, in1, in2Of(in1));
        assert bits == kindBits(free) : "bits " + bits + " of " + Long.toHexString(free);
        return bits;
    }

    /**
     * As {@link #mapBits} for the view {@code free & committed}: no empty bit, and bit {@link #holeKinds} when the
     * view is the whole segment.
     */
    private int viewBits(long view) {
        long in1 = in1Of(view);
        int bits = bitsOf(view, in1, in2Of(in1)) | (view == allFree ? 1 << holeKinds : 0);
        assert bits == (kindBits(view) | (view == allFree ? 1 << holeKinds : 0));
        return bits;
    }

    /** The slices inside wholly free aligned groups of the second kind in {@code free}. */
    private long in1Of(long free) {
        return (runsOf(free, kind1) & groupBase1) * groupMask1;
    }

    /** The slices inside wholly free aligned groups of the third kind, from {@code in1}. */
    private long in2Of(long in1) {
        return (runsOf(in1, kind2) & groupBase2) * groupMask2;
    }

    /** Bit {@code i} set when slices {@code i} to {@code i + n - 1} are all free: {@code log n} rounds of shift-and. */
    private static long runsOf(long free, int n) {
        long m = free;
        for (int have = 1; have < n;) {
            int step = Math.min(have, n - have);
            m &= m >>> step;
            have += step;
        }
        return m;
    }

    /**
     * Kind bits of a word: bit 0 a slice outside the second kind's groups, bit 1 a group of the second kind outside
     * the third's, bit 2 a group of the third kind.
     */
    private static int bitsOf(long word, long in1, long in2) {
        return ((word & ~in1) != 0 ? 1 : 0) | ((in1 & ~in2) != 0 ? 2 : 0) | (in2 != 0 ? 4 : 0);
    }

    /** Reference computation of {@link #bitsOf}, for assertions. */
    private int kindBits(long free) {
        int bits = 0;
        // The groups of kind m-1, by their first slice; slices of the groups of kind m, once known.
        long lower = free;
        for (int m = 1; m <= holeKinds; m++) {
            long upper = m < holeKinds ? groups(lower, m) : 0;
            if ((lower & ~inGroups(upper, m)) != 0) {
                bits |= 1 << m - 1;
            }
            lower = upper;
        }
        return bits;
    }

    /**
     * From {@code lower}, the first slices of the wholly free groups of kind {@code m - 1}, those of kind {@code m}:
     * a group is whole when the {@code ratio} groups of the kind below that make it are.
     */
    private long groups(long lower, int m) {
        long groups = lower;
        int unit = kinds[m - 1];
        int r = ratio[m];
        for (int have = 1; have < r;) {
            int step = Math.min(have, r - have);
            groups &= groups >>> step * unit;
            have += step;
        }
        return groups & kindBase[m];
    }

    private long inGroups(long starts, int m) {
        return starts == 0 ? 0 : starts * ((1L << kinds[m]) - 1);
    }

    /**
     * Where a span of {@code n} slices goes in {@code view}: a view of {@code free & committed} if
     * {@code committedOnly}, else a partly used segment's {@code free}. {@link #NO_GROUP} when it has no group for
     * {@code map} (a stale bit), -1 when none has room; else the lowest start that cuts no wholly free group of a
     * kind longer than the span, or when every start does, the lowest of the shortest such kind.
     */
    int findSpanStart(long view, int n, int map, boolean committedOnly) {
        long in1 = in1Of(view);
        long in2 = in2Of(in1);
        if (map == holeKinds ? view != allFree
                : (!committedOnly && view == allFree) || (bitsOf(view, in1, in2) >>> map & 1) == 0) {
            return NO_GROUP;
        }
        int k = kindOf[n];
        long starts;
        if (k < 0) {
            starts = runsOf(view, n) & startsOf[n];
        } else if (k == 0) {
            starts = view;
        } else if (k == 1) {
            starts = in1 & kindBase[1];
        } else {
            starts = in2 & kindBase[2];
        }
        if (starts == 0) {
            return -1;
        }
        int up = longerFrom[n];
        if (up <= 1) {
            long tight = starts & ~in1;
            if (tight != 0) {
                return Long.numberOfTrailingZeros(tight);
            }
        }
        if (up <= 2) {
            long tight = starts & ~in2;
            if (tight != 0) {
                return Long.numberOfTrailingZeros(tight);
            }
        }
        return Long.numberOfTrailingZeros(starts);
    }

    /**
     * After a CAS of the segment's free slices: first the free maps, then the committed view. Every change of a bit is
     * seen by the CAS that made it and a set is unconditional, so a bit is never left false for a segment that earns
     * it; a clear re-reads the segment ({@link #unmark}).
     */
    void updateMaps(Segment segment, long before, long after) {
        applyBits(segment, mapBits(before), mapBits(after));
        updateView(segment, after);
    }

    /** {@code committed} is read after the CAS; the last CAS of a segment reads its final view. */
    private void updateView(Segment segment, long free) {
        if (committedBase < 0) {
            return;
        }
        long committed = segment.committed;
        int now = viewBits(free & committed);
        int id = segment.id;
        AtomicLongArray maps = this.maps;
        int words = wordsPerMap(maps);
        for (int map = 0; map <= holeKinds; map++) {
            boolean set = (maps.get((committedBase + map) * words + (id >>> 6)) >>> id & 1) != 0;
            boolean earned = (now >>> map & 1) != 0;
            if (earned && !set) {
                mark(committedBase + map, id);
            } else if (set && !earned) {
                unmarkView(map, id, free, committed);
            }
        }
    }

    /** Clears bit {@code id} of the view's map, found wrong; sets it again if the segment changed and earns it. */
    private void unmarkView(int map, int id, long seen, long seenCommitted) {
        if (clear(committedBase + map, id)) {
            Segment segment = segmentWithId(regions, id);
            if (segment != null && (segment.free != seen || segment.committed != seenCommitted)) {
                unmarkViewRecheck(map, segment);
            }
        }
    }

    private void unmarkViewRecheck(int map, Segment segment) {
        long view = segment.free & segment.committed;
        if (map == holeKinds ? view == allFree : kindBit(map, view)) {
            mark(committedBase + map, segment.id);
        }
    }

    private void unmarkView(int map, int id) {
        if (clear(committedBase + map, id)) {
            Segment segment = segmentWithId(regions, id);
            long view = segment == null ? 0 : segment.free & segment.committed;
            boolean has = map == holeKinds ? view == allFree : kindBit(map, view);
            assert segment == null || has == ((viewBits(view) >>> map & 1) != 0);
            if (segment != null && has) {
                mark(committedBase + map, id);
            }
        }
    }

    private void applyBits(Segment segment, int was, int now) {
        if (was == now) {
            return;
        }
        int id = segment.id;
        for (int changed = was ^ now; changed != 0; changed &= changed - 1) {
            int map = Integer.numberOfTrailingZeros(changed);
            if ((now >>> map & 1) != 0) {
                mark(map, id);
            } else {
                unmark(map, id);
            }
        }
    }

    private boolean kindBit(int map, long w) {
        if (map == 0) {
            return (w & ~in1Of(w)) != 0;
        }
        long in1 = in1Of(w);
        return map == 1 ? (in1 & ~in2Of(in1)) != 0 : in2Of(in1) != 0;
    }

    private Segment segmentWithId(Region[] regions, int id) {
        int index = id >>> idShift;
        if (index >= regions.length) {
            return null;
        }
        Region region = regions[index];
        int segmentIndex = id & (1 << idShift) - 1;
        return segmentIndex < region.segmentCount ? region.segments[segmentIndex] : null;
    }

    /** Sets the bit; again in the longer copy if {@link #growMaps} replaced the array meanwhile. */
    private void mark(int map, int id) {
        AtomicLongArray maps = this.maps;
        long bit = 1L << id;
        for (;;) {
            int i = word(maps, map, id);
            long word = maps.get(i);
            if ((word & bit) != 0 || maps.compareAndSet(i, word, word | bit)) {
                AtomicLongArray now = this.maps;
                if (now == maps) {
                    return;
                }
                maps = now;
            }
        }
    }

    /**
     * Returns whether it was set. Not retried in a copy that replaced the array meanwhile: a lost clear leaves a stale
     * bit, which the next claim corrects.
     */
    private boolean clear(int map, int id) {
        AtomicLongArray maps = this.maps;
        int i = word(maps, map, id);
        long bit = 1L << id;
        for (;;) {
            long word = maps.get(i);
            if ((word & bit) == 0) {
                return false;
            }
            if (maps.compareAndSet(i, word, word & ~bit)) {
                return true;
            }
        }
    }

    /** Clears the bit, found wrong by a claim; sets it again if a racy read of free says a release earned it. */
    private void unmark(int map, int id) {
        if (clear(map, id)) {
            Segment segment = segmentWithId(regions, id);
            if (segment != null && (mapBits(segment.free) >>> map & 1) != 0) {
                mark(map, id);
            }
        }
    }

    /**
     * Under {@link #lock}: replaces {@link #maps} by a longer copy before region {@code index} is published. Copied
     * before and after the switch, so a {@link #mark} that landed in the old array meanwhile is carried over.
     */
    private void growMaps(int index) {
        AtomicLongArray old = maps;
        int count = mapCount;
        int words = wordsPerMap(old);
        int needed = ((index + 1 << idShift) + Long.SIZE - 1) >>> 6;
        if (needed <= words) {
            return;
        }
        int grownWords = Math.max(needed, 2 * words);
        AtomicLongArray grown = new AtomicLongArray(grownWords * count);
        copyMaps(old, words, grown, grownWords);
        maps = grown;
        copyMaps(old, words, grown, grownWords);
    }

    private int wordsPerMap(AtomicLongArray maps) {
        return maps.length() / mapCount;
    }

    private int word(AtomicLongArray maps, int map, int id) {
        return map * wordsPerMap(maps) + (id >>> 6);
    }

    private static void copyMaps(AtomicLongArray from, int words, AtomicLongArray to, int toWords) {
        for (int map = 0; map < from.length() / words; map++) {
            for (int w = 0; w < words; w++) {
                long bits = from.get(map * words + w);
                int i = map * toWords + w;
                for (;;) {
                    long word = to.get(i);
                    if ((word | bits) == word || to.compareAndSet(i, word, word | bits)) {
                        break;
                    }
                }
            }
        }
    }

    /**
     * Any thread, no lock: claims {@code segmentCount} consecutive empty segments of one region, mapping one when none
     * has them; -1 when a region cannot hold that many. Every slice is committed; give them back with {@link
     * Region#releaseSegments}. {@code heap} is as for {@link #reclaim}.
     */
    long claimSegments(int segmentCount, Heap heap) {
        try {
            return claimSegmentsOnce(segmentCount);
        } catch (OutOfMemoryError e) {
            if (!reclaimCanServe(e, mmap != null)) {
                throw e;
            }
            reclaim(heap);
            return claimSegmentsOnce(segmentCount);
        }
    }

    private long claimSegmentsOnce(int segmentCount) {
        for (;;) {
            if (segmentCount > regionSegments) {
                // regions are one segment each now, or too small
                return -1;
            }
            Region[] regions = this.regions;
            for (int i = 0; i < regions.length; i++) {
                Region region = regions[i];
                int first = region.claimSegments(segmentCount);
                if (first >= 0) {
                    region.commitSegments(first, segmentCount);
                    return encodeLocation(i << idShift | first, 0);
                }
            }
            long location = addRegion(regions, false, 0, segmentCount);
            if (location >= 0) {
                region(location).commitSegments(firstSegment(location), segmentCount);
                return location;
            }
        }
    }

    /** The location a claim returns ({@link #claimSpan}, {@link #claimSegments}): {@code segmentId << 32 | slice}. */
    private static long encodeLocation(int segmentId, int startSlice) {
        return (long) segmentId << 32 | (startSlice & 0xffffffffL);
    }

    Region region(long location) {
        return regions[(int) (location >>> 32) >>> idShift];
    }

    Segment segment(long location) {
        return region(location).segments[firstSegment(location)];
    }

    int startSlice(long location) {
        return (int) location;
    }

    int firstSegment(long location) {
        return (int) (location >>> 32) & (1 << idShift) - 1;
    }

    /** Under {@link #lock}: gives every region back and lets none be added; only once nothing can touch them. */
    void close() {
        if (PlatformDependent.isJfrEnabled()) {
            PageStoreJfr.remove(this);
        }
        lock.lock();
        try {
            closed = true;
            Region[] regions = this.regions;
            this.regions = NO_REGIONS;
            Throwable failure = null;
            for (Region region : regions) {
                if (region.released) {
                    continue;
                }
                try {
                    region.releaseMemory();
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
        } finally {
            lock.unlock();
        }
    }

    /**
     * Netty's {@link OutOfDirectMemoryError}, or the JDK's for a direct buffer: "Cannot reserve N bytes of direct
     * buffer memory", "Direct buffer memory" before JDK 17. Any other, the Java heap's included, is not.
     */
    private static boolean isDirectMemoryLimit(OutOfMemoryError e) {
        if (e instanceof OutOfDirectMemoryError) {
            return true;
        }
        String message = e.getMessage();
        return message != null && message.contains("irect buffer memory");
    }

    /**
     * Whether a reclaim can serve a charge that failed with {@code e}: Netty's error always; the JDK's only while the
     * regions are one segment each, the only memory of the store the JDK reserves. After mapping was given up, mapped
     * regions may remain: the JDK's error is then retried, at most one extra slow path.
     */
    static boolean reclaimCanServe(OutOfMemoryError e, boolean mappedRegions) {
        return e instanceof OutOfDirectMemoryError || !mappedRegions && isDirectMemoryLimit(e);
    }

    /** Not 0: a slice stamped after the pass read the clock has a negative wait and must count as idle too. */
    private static final long RECLAIM_DELAY = Long.MIN_VALUE;

    /**
     * Any thread, after a charge to the direct memory limit failed: gives back everything this store holds free, with
     * no delay and no byte budget. First the empty chunks of {@code heap} (its lock held or owned by the caller, or
     * null), of the calling thread's own heap, and of every other stripe whose lock is free; then one pass over every
     * segment: as the purger if no other thread is, else next to it, without waiting, over the free slices it does not
     * hold. Returns the bytes given back. No promise that the retry succeeds: the run the purger holds is not given
     * back, and a concurrent allocation can take the credited bytes first.
     */
    long reclaim(Heap heap) {
        PageStoreReclaimEvent event = PageStoreEvents.beginReclaim();
        allocator.releaseEmptyChunks(heap);
        long now = nanoTime();
        boolean purger = PURGING.compareAndSet(this, 0, 1);
        long gaveBack;
        if (purger) {
            try {
                gaveBack = purge(now, RECLAIM_DELAY, Long.MAX_VALUE, true);
            } finally {
                purging = 0;
            }
        } else {
            gaveBack = purge(now, RECLAIM_DELAY, Long.MAX_VALUE, false);
        }
        PageStoreEvents.endReclaim(event, gaveBack, !purger);
        return gaveBack;
    }

    /** Any thread, after it freed slices at {@code now}: only the release that finds it unarmed writes. */
    void armPurge(long now) {
        if (armed == 0 && ARMED.compareAndSet(this, 0, 1)) {
            armedAt = now;
        }
    }

    /**
     * Any thread, from the allocation paths: runs one purge pass if due, as the only purger (CAS on {@link #purging};
     * a loser goes on allocating). Due: armed {@link PageStoreConfig#purgeDelayNanos} ago, and {@link
     * PageStoreConfig#purgeCheckNanos} since the last pass. Disarms before the pass, so a release during it arms the
     * next.
     */
    void purgeIfDue(long now) {
        if (PlatformDependent.isJfrEnabled()) {
            PageStoreJfr.poll();
        }
        if (!isDue(now) || !PURGING.compareAndSet(this, 0, 1)) {
            return;
        }
        try {
            if (isDue(now)) {
                lastPurgeNanos = now;
                armed = 0;
                purge(now, config.purgeDelayNanos, PURGE_BYTES, true);
            }
        } finally {
            purging = 0;
        }
    }

    private boolean isDue(long now) {
        return now - lastPurgeNanos >= config.purgeCheckNanos && armed != 0
                && now - armedAt >= config.purgeDelayNanos;
    }

    /** Purger: arms the next pass as if armed {@code waited} before {@code now}, unless armed to be due sooner. */
    private void rearm(long now, long waited) {
        if (armed == 0 || now - armedAt < waited) {
            armedAt = now - waited;
            armed = 1;
        }
    }

    /** Purger: slices or a region short of the delay were left; records the longest wait; {@link #purge} rearms. */
    void recordSkippedWait(long waited) {
        if (!skipped || waited > longestWait) {
            skipped = true;
            longestWait = waited;
        }
    }

    /**
     * One pass: first the abandoned chunks, then every segment in turn from where the last pass stopped, until {@link
     * #PURGE_BYTES} are given back (the call that reaches it is made whole). A pass that stops short, or skipped
     * slices, arms the next. {@code purger}: whether this thread holds {@link #purging}; if not (a {@link #reclaim})
     * the pass starts at the first segment, has no byte limit and writes none of the purger's state.
     */
    private long purge(long now, long delay, long bytes, boolean purger) {
        long gaveBack = 0;
        if (purger) {
            skipped = false;
            if (allocator.drainAbandonedChunks()) {
                rearm(now, 0);
            }
        }
        Region[] regions = this.regions;
        int count = regions.length;
        int first = purger && nextRegion < count ? nextRegion : 0;
        int from = purger && first == nextRegion ? nextSegment : 0;
        long budget = bytes;
        // Region first from segment from on, every other region, then region first up to segment from.
        for (int k = 0; k <= count && count != 0; k++) {
            int index = first + k < count ? first + k : first + k - count;
            Region region = regions[index];
            int start = k == 0 ? from : 0;
            // a region of one segment is given back whole or not at all: visited once, as its first segment
            int end = Math.min(k < count ? region.segmentCount : from,
                    region.mapped ? region.segmentCount : 1);
            for (int segmentIndex = start; segmentIndex < end && !region.released; segmentIndex++) {
                long given = region.mapped ?
                        purgeSegment(region.segments[segmentIndex], now, delay, budget, purger) :
                        releaseIfIdle(region, now, delay);
                gaveBack += given;
                budget -= given;
                if (budget <= 0) {
                    assert purger : "only the delayed pass has a finite budget";
                    // This segment may have more: the next pass starts on it.
                    nextRegion = index;
                    nextSegment = segmentIndex;
                    rearm(now, config.purgeDelayNanos);
                    return gaveBack;
                }
            }
        }
        if (purger && skipped) {
            rearm(now, longestWait);
        }
        return gaveBack;
    }

    /**
     * Purger, or a reclaim next to it: purges the free slices of {@code segment} idle for {@code delay}, one {@link
     * MmapRegionSource#purge} call per run of consecutive slices, until {@code budget} bytes; returns the bytes
     * purged. The slices are claimed by CAS before the call and freed after, a throw included, so a concurrent claim
     * never waits for the purger.
     */
    private long purgeSegment(Segment segment, long now, long delay, long budget, boolean purger) {
        long bytes = 0;
        long candidates = segment.idleSlices(segment.free, now, delay);
        while (candidates != 0 && bytes < budget) {
            long run = lowestRun(candidates);
            candidates &= ~run;
            long held = segment.claimIdle(run, now, delay);
            try {
                while (held != 0 && bytes < budget) {
                    long bits = lowestRun(held);
                    held &= ~bits;
                    purgeSliceRun(segment, bits, purger);
                    bytes += Long.bitCount(bits) * (long) segment.sliceSize;
                }
            } finally {
                if (held != 0) {
                    segment.unclaim(held);
                }
            }
        }
        return bytes;
    }

    /**
     * Purger, for a region of one segment, which cannot be purged in part: gives it back whole if every slice was free
     * for the delay. Its segments are claimed whole first, so a concurrent claim either took its span before, and the
     * region stays, or finds it gone.
     */
    private long releaseIfIdle(Region region, long now, long delay) {
        if (!region.isEmpty()) {
            return 0;
        }
        long waited = region.shortestWait(now);
        if (waited < delay) {
            recordSkippedWait(waited);
            return 0;
        }
        int claimed = region.claimEmptyPrefix();
        if (claimed == region.segmentCount && region.shortestWait(now) >= delay && releaseIdleRegion(region)) {
            return region.length;
        }
        region.unclaimSegments(0, claimed);
        return 0;
    }

    /** Purger, holding every segment: gives the region back under {@link #lock}, unless the store closed. */
    private boolean releaseIdleRegion(Region region) {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            region.releaseMemory();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Purger, or a reclaim next to it, holding the consecutive slices {@code bits}: purges, credits and frees them
     * ({@link Region#purgeHeld}). Credited before freed, so a claim cannot find them uncommitted and charge them again.
     */
    private void purgeSliceRun(Segment segment, long bits, boolean purger) {
        try {
            if (!segment.region.purgeHeld(segment.indexInRegion, 1, bits)) {
                // the slices stay committed and free for the next pass; a reclaim arms it as any thread does, since it
                // may not write the purger's state
                if (purger) {
                    recordSkippedWait(config.purgeDelayNanos);
                } else {
                    armPurge(nanoTime());
                }
            }
        } finally {
            segment.unclaim(bits);
        }
    }

    /** One purge call's slices: the lowest run of set bits of {@code bits}, which is not 0. */
    private static long lowestRun(long bits) {
        int start = Long.numberOfTrailingZeros(bits);
        int length = Long.numberOfTrailingZeros(~(bits >>> start));
        return length == Long.SIZE ? -1L : (1L << length) - 1 << start;
    }

    void purgeFailed(Throwable cause) {
        long before = PURGE_FAILURES.getAndIncrement(this);
        if (before == 0) {
            logger.warn("Cannot purge memory of the page store: it stays committed. Further failures are logged at "
                    + "debug level.", cause);
        } else {
            logger.debug("Cannot purge memory of the page store ({} failures).", before + 1, cause);
        }
    }
}
