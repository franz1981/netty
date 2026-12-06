# netty-incubator-allocator

A pooling allocator for Netty `ByteBuf`s, with separate page stores for heap and direct memory. It is
**incubating and opt-in**: adding the dependency does not select it. Its API, class names, package,
property names and JFR event names may change in any release, including a bugfix release.

## What it is

`io.netty.incubator.allocator.AdaptiveByteBufAllocator` is a pooling `ByteBufAllocator`. It has the same simple name
as `io.netty.buffer.AdaptiveByteBufAllocator`, which is why the package is the only part of an import that tells them
apart. The Maven artifact is `io.netty:netty-incubator-allocator`, the Java module is `io.netty.incubator.allocator`.

## What it does differently from the adaptive allocator (high level)

- Each allocator has a heap store and a direct store, shared by its threads. Stores divide regions into
  segments and segments into 64 KiB slices. Direct segments are 2 or 4 MiB; heap segments have a
  separately configurable size.
- Pooled size-class chunks occupy spans of slices. Larger buffers can occupy a span or consecutive
  whole segments of a mapped region. Buffers outside the store's supported sizes, and contention
  fallbacks, use separate allocations.
- Magazines belong to stripe heaps protected by locks, or to a thread's own heap. A thread-local heap
  requires a `FastThreadLocalThread` that cleans up its fast thread locals and either an associated
  Netty executor or `useCachedMagazinesForNonEventLoopThreads=true`. Low-memory mode disables these
  heaps unless configured otherwise.
- With mapped direct regions, free slices can be purged in place with `madvise(MADV_DONTNEED)`.
  Non-mapped direct regions are allocated through Netty's direct-memory backend and released whole
  when idle. Heap regions become reclaimable by the JVM when released.

## How to enable it

1. Add the dependency, next to `netty-buffer`:

   ```xml
   <dependency>
     <groupId>io.netty</groupId>
     <artifactId>netty-incubator-allocator</artifactId>
     <version>${netty.version}</version>
   </dependency>
   ```

2. Select it as Netty's default allocator with `-Dio.netty.allocator.type=pagestore`.
   `ByteBufAllocator.DEFAULT` is then this allocator. If the class is missing, Netty logs a warning and uses
   the adaptive allocator. Other loading or construction failures are logged at ERROR and also fall back to
   the adaptive allocator.

   On the module path, resolve the optional module with
   `--add-modules io.netty.incubator.allocator`.

   Alternatively, construct `new io.netty.incubator.allocator.AdaptiveByteBufAllocator()`.

On the module path, `netty-buffer` exports `io.netty.buffer.internal` to this module only, for the access the
allocator needs.

## Features and tunables

All are system properties, read once when the class that owns them loads. Size properties take
integer byte values; `segmentPurgeDelay` takes milliseconds. The `segment*` and `heapSegmentSize`
values are rounded and clamped as described below. Effective values are logged at DEBUG, with a
WARN when a parsed value is changed.

| Property | Default | What it does |
|---|---|---|
| `io.netty.allocator.pagestore.mmap` | `false` | Use mapped direct regions when available. Otherwise, allocate one-segment regions through Netty's direct-memory backend. |
| `io.netty.allocator.pagestore.segmentSize` | 4 MiB (2 MiB in low-memory mode) | The segment size; rounded to a multiple of 2 MiB, 2 to 4 MiB. |
| `io.netty.allocator.pagestore.segmentRegionSize` | 64 segments | Size of an `mmap` region: 2 to 64 segments, a multiple of the segment size. `0`: non-mapped regions of one segment. |
| `io.netty.allocator.pagestore.heapSegmentSize` | segment size minus 64 KiB | Segment size of the heap allocator: 3 to 64 slices, rounded down to whole slices. |
| `io.netty.allocator.pagestore.segmentPurgeDelay` | 4000 (ms) | How long a free slice stays free before a purge. Clamped to 10 to 600000. |
| `io.netty.allocator.pagestore.lowMemory` | `true` if the max heap is at most 512 MiB | Low-memory mode, see below. |
| `io.netty.allocator.pagestore.disableThreadLocalMagazinesOnLowMemory` | `true` | `true`: in low-memory mode no thread has a heap of its own. `false` keeps them. |
| `io.netty.allocator.pagestore.useCachedMagazinesForNonEventLoopThreads` | `false` | Allow eligible `FastThreadLocalThread`s without an associated Netty executor to have their own heap. Thread cleanup and low-memory restrictions still apply. |
| `io.netty.allocator.pagestore.chunkPurgeInterval` | `4` (minimum 1) | How often, in chunks' worth of allocations, a size-class magazine applies the notes left by other threads. |
| `io.netty.allocator.pagestore.magazineBufferQueueCapacity` | `1024` | Capacity of each heap's buffer-object pool (stripe or thread-local). Below 2 the allocator class fails to initialize. It pools buffer objects, not their memory. |

**mmap (opt-in) and native access.** With `-Dio.netty.allocator.pagestore.mmap=true`, direct regions are `mmap`'d and
idle slices are purged with `madvise`. This needs Java 23 or later, Linux on x86_64 or aarch64, native access for the
module (`--enable-native-access=ALL-UNNAMED` on the class path, `--enable-native-access=io.netty.incubator.allocator`
on the module path) and a non-zero `segmentRegionSize`. When a requirement is missing, the allocator uses non-mapped
one-segment regions through Netty's direct-memory backend and logs the reason at DEBUG. It is never linked inside a
GraalVM native image. At startup it logs a WARN on a Linux kernel older than 6.17, where `madvise(MADV_DONTNEED)` holds
the process-wide `mmap_lock` (it names Linux commit a6fde7add78d; a kernel with a backport is not affected). Idle mapped
slices are purged, but a region stays mapped until the allocator is garbage-collected: one that lives as long as the
JVM, as `ByteBufAllocator.DEFAULT` does, keeps the address space of the most regions it ever held.

If an `mmap` system call fails while adding a region, the allocator logs a warning and uses
non-mapped regions for subsequent additions. Previously mapped regions remain available.

Mapped slices are charged to Netty's direct memory counter when it is enabled. With the counter disabled, as by
`-Dio.netty.maxDirectMemory=0`, neither Netty's nor the JDK's direct memory limit bounds mapped memory. The allocator
still purges and unmaps it itself, its metrics and the page-store JFR events stay available, and
`PlatformDependent.usedDirectMemory()` reports -1.

**Purge.** Releasing a span arms the store's purge. After `segmentPurgeDelay`, an allocation path
that checks the clock can run a pass. One delayed purger runs at a time; each pass stops once it has
returned 64 MiB, and the next pass resumes there. A released mapped run of at least 32 MiB is
purged on the releasing thread, including an event-loop thread.

If Netty's direct-memory counter refuses a charge, the allocator reclaims accessible free memory
and retries once. It also does this for a JDK direct-buffer limit failure when the store is using
non-mapped regions. Reclaim ignores the purge delay and the 64 MiB pass budget. It releases empty
chunks from the calling heap and stripes whose locks it can acquire, then visits the store's free
memory. It does not take other threads' private heaps or wait for another purger. Concurrent
allocations or a purge already in progress can prevent the retry from succeeding.

**Low memory.** With `lowMemory` on: one stripe heap; only the size classes up to 16896 bytes are pooled, and a
larger buffer is an allocation of its own, freed with it, as in Netty's adaptive allocator in the same mode, except
with `mmap` regions, where a buffer above 256 KiB is a span of the store's slices, or whole segments above a segment,
and goes back with the purge; the default segment size is 2 MiB; and no thread has a heap of its own unless
`disableThreadLocalMagazinesOnLowMemory=false`, which gives threads their heaps as outside low-memory mode, for those
size classes and, with `mmap` regions, for the spans.

**Contention.** A thread without a heap of its own tries each stripe's lock twice, and stripes are added as
contention asks, up to twice the available processors rounded up to a power of two. When every lock stays taken the
buffer is allocated on its own, unpooled, and freed with it. In low-memory mode there is one stripe: any contention on
its lock does this, for every thread unless `disableThreadLocalMagazinesOnLowMemory=false`.

**When the allocator asks the JVM for memory directly.** A buffer that is not pooled is allocated on its own and freed
with its release:
- in low-memory mode, every size above 16896 bytes, or with `mmap` on every size above 16896 bytes up to 256 KiB;
- under contention, as above;
- a direct buffer larger than one segment, with `mmap` off (the default): a region is then one segment, so a buffer that
  needs two or more has no run to take. With 4 MiB segments that is every direct buffer above 4 MiB. With `mmap` on,
  such a buffer takes consecutive segments of one region, up to the region size (`segmentRegionSize`);
- a heap buffer larger than one heap segment (`heapSegmentSize`), with `mmap` on or off: the heap allocator's regions
  are always one segment.

What a direct one costs depends on the path Netty takes for direct memory on that JVM:
- a plain `malloc`, not zeroed: on JDK 8 by default; on JDK 9 to 24 with
  `-Dio.netty.tryReflectionSetAccessible=true --add-opens java.base/java.nio=ALL-UNNAMED`; on JDK 25 and later with
  native access for `io.netty.common` (`--enable-native-access=ALL-UNNAMED` on the class path,
  `--enable-native-access=io.netty.common` on the module path). With `--sun-misc-unsafe-memory-access=allow`, JDK 25
  and later choose as JDK 9 to 24 do, and native access does not change the choice;
- otherwise `ByteBuffer.allocateDirect` on JDK 9 to 24, zeroed: a buffer near the JDK's direct memory limit can
  trigger `System.gc()` and sleeps before it fails;
- otherwise a shared `Arena` per buffer on JDK 25 and later, zeroed.

A separate heap allocation uses a fresh `byte[]`, as Netty's unpooled heap buffers do. The JVM
normally zeroes it; Netty can avoid that initialization when
`jdk.internal.misc.Unsafe.allocateUninitializedArray` is available.

**JFR events.** Registered only when a Flight Recorder exists (`-Dio.netty.jfr.enabled=false` keeps Netty away from
`jdk.jfr`), and all disabled until a recording setting enables them. Category `Netty` / `Page Store`:
`io.netty.pagestore.AllocateBuffer`, `ReallocateBuffer`, `FreeBuffer`, `AllocateChunk`, `FreeChunk`, `PageStoreMap`,
`PageStoreUnmap`, `PageStorePurge`, `PageStoreReclaim` (a charge the direct memory limit refused, and what the
allocator gave back before trying it again), and `PageStoreState` (a periodic event, 1 s, with the address ranges of every
region's slices by state: claimed, free with memory, purged, never used).

**Other.** BlockHound integration (a service file in the jar) and GraalVM native-image configuration
(`META-INF/native-image/io.netty/netty-incubator-allocator/`).

**What a heap keeps.** Each thread-local or stripe heap has a shared 4 MiB budget for empty
size-class chunks retained on its reuse queues. The budget is fixed, not a system property.
A per-size-class queue limit can cause an empty chunk to be returned sooner.

Current allocation chunks and chunks with live buffers are outside this budget, so it is not a
bound on the heap's total retained memory. An empty chunk that is not kept returns its span on an
owner-thread release or a release under the stripe lock; otherwise, the owner applies the remote
release later. Decay can return an inactive size class's empty current and queued chunks, but
decay depends on allocation progress as well as time. Heap closure returns its empty chunks.
Reclaim releases the calling heap's empty chunks and those of stripes it can lock; other threads'
private heaps keep theirs.

## Known limitations

A fresh allocator's first small pooled heap buffer allocates an entire heap segment. With the
normal defaults, that is 4 MiB minus 64 KiB, about 3.94 MiB, compared with the existing adaptive
allocator's initial 128 KiB chunk. This matters for many short-lived or lightly used allocator
instances; long-lived ones reuse the segment. Changing `heapSegmentSize` changes this cost.

There is no background purge timer. Delayed purge and heap decay depend on subsequent allocation
activity. Releasing a buffer does not generally mean its memory is immediately returned. Large
mapped runs have the synchronous release behaviour described above.

Purging a mapped region returns physical pages but retains its virtual address range until
allocator cleanup. A JVM-lifetime allocator can retain the address space of its peak mapped
capacity. Cleanup is not exposed as a public close operation.

A buffer that outlives the heap of the thread that allocated it, and is never released, keeps
re-arming the purge: while something allocates, a pass runs every `segmentPurgeDelay`.

If purge-on-release throws an `Error`, release can throw after the buffer's reference count has
reached zero. The segments are returned as committed memory and purge is re-armed, but the
buffer-recycling step is bypassed, its leak record can remain open, and the purge JFR event is not
completed. Cleanup of these failure paths is deferred.

## References

Related designs, for comparison. Not a claim that this module copies them.

- Leijen, Zorn, de Moura, *Mimalloc: Free List Sharding in Action*, MSR-TR-2019-18, June 2019.
  https://www.microsoft.com/en-us/research/publication/mimalloc-free-list-sharding-in-action/ (v1-era; it does not
  describe purge delays).
- mimalloc docs, "Environment Options" (page header "mi-malloc 3.6/2.5/1.15", undated):
  `MIMALLOC_PURGE_DELAY`, 1000 ms by default in v3. https://microsoft.github.io/mimalloc/environment.html
- mimalloc v3.7.0 (1ed67b5156a7), `src/arena/arena-alloc.c:397-416`: a freed arena range is purged in free when the
  delay is 0 or the range is at least `arena_purge_immediate_size`, otherwise its purge is delayed.
  https://github.com/microsoft/mimalloc/blob/1ed67b5156a763441d2ec3c20221a7b3cd866129/src/arena/arena-alloc.c#L397-L416
- jemalloc 5.3.0 (54eaed1d8b56), `TUNING.md`: decay time, and background threads for purging, opt-in.
  https://github.com/jemalloc/jemalloc/blob/5.3.0/TUNING.md
- jemalloc 5.3.0, `src/extent.c:940-946`: a freed extent at or above `oversize_threshold` is purged eagerly.
  https://github.com/jemalloc/jemalloc/blob/54eaed1d8b56b1aa528be3bdd1877e59c56fa90c/src/extent.c#L940-L946
- Hunter et al., *Beyond malloc efficiency to fleet efficiency: a hugepage-aware memory allocator*, OSDI '21, July 2021.
  https://www.usenix.org/conference/osdi21/presentation/hunter
- tcmalloc, `docs/tuning.md:114-132` at 6cb4939e97a0 (no tags; HEAD on 2026-11-18): memory is released from the page
  heap by a background thread at a set rate.
  https://github.com/google/tcmalloc/blob/6cb4939e97a057a7ecea2d277e0d77706c2fb820/docs/tuning.md#L114-L132

Fetched and checked 2026-11-18; the docs pages carry no date, so check them against the version you run.
