# netty-incubator-allocator

An allocator for Netty `ByteBuf`s that takes all its memory from one shared page store. It is **incubating and
opt-in**: nothing selects it unless you ask, and its API, class names, package, property names and JFR event names
may change in any release, including a bugfix one.

## What it is

`io.netty.incubator.allocator.AdaptiveByteBufAllocator` is a pooling `ByteBufAllocator`. It has the same simple name
as `io.netty.buffer.AdaptiveByteBufAllocator`, which is why the package is the only part of an import that tells them
apart. The Maven artifact is `io.netty:netty-incubator-allocator`, the Java module is `io.netty.incubator.allocator`.

## What it does differently from the adaptive allocator (high level)

- All memory comes from a `PageStore`, shared by every thread of the allocator: 64 KiB slices, cut from segments (2 or
  4 MiB), which sit in regions. The direct and the heap side of the allocator each have a store of their own.
- Up to the largest size class a buffer is a slot of a chunk that is a span of slices of one size class. Above it, up
  to a segment, a span holds one buffer alone; larger buffers, or buffers when no span can be had, get a one-shot chunk
  that is freed with them.
- Magazines are grouped in stripe heaps, each guarded by one lock. An event-loop thread gets a heap of its own, which
  needs no lock, if Netty cleans up its `FastThreadLocal`s when it ends
  (`FastThreadLocalThread.currentThreadWillCleanupFastThreadLocals()`, true for the threads of Netty's
  `DefaultThreadFactory`). See the properties for other threads and for low-memory mode.
- Idle memory is given back to the OS, after a delay (see below). With `mmap` regions, free slices are purged in
  place with `madvise(MADV_DONTNEED)`. Regions of one `malloc`'d segment are freed whole once all their slices are free.

## How to enable it

1. Add the dependency, next to `netty-buffer`:

   ```xml
   <dependency>
     <groupId>io.netty</groupId>
     <artifactId>netty-incubator-allocator</artifactId>
     <version>${netty.version}</version>
   </dependency>
   ```

2. Select it as Netty's default allocator, `ByteBufAllocator.DEFAULT` and `ByteBufUtil.DEFAULT_ALLOCATOR`:
   `-Dio.netty.allocator.type=pagestore`. If the class cannot be loaded (the dependency is missing), `ByteBufUtil`
   logs a warning and uses the adaptive allocator. On the module path nothing requires this module: resolve it with
   `--add-modules io.netty.incubator.allocator`.

   Or build it yourself: `new io.netty.incubator.allocator.AdaptiveByteBufAllocator()`.

3. Quarkus: `quarkus.netty.allocator-type=pagestore`, with the dependency above on the class path. This key is read
   from a Quarkus change that is not in this repository; check that your Quarkus version has it.

On the module path, `netty-buffer` exports `io.netty.buffer.internal` to this module only, for the access the
allocator needs.

## Features and tunables

All are system properties, read once when the class that owns them loads. The `segment*` and `heapSegmentSize`
values are clamped as the table says, logged at DEBUG, and logged at WARN when the clamp changed what was set.

| Property | Default | What it does |
|---|---|---|
| `io.netty.allocator.pagestore.mmap` | `false` | Direct regions are `mmap(2)` regions (see below). Off: `malloc`'d segments. |
| `io.netty.allocator.pagestore.segmentSize` | 4 MiB (2 MiB in low-memory mode) | The segment size; rounded to a multiple of 2 MiB, 2 to 4 MiB. |
| `io.netty.allocator.pagestore.segmentRegionSize` | 64 segments | Size of an `mmap` region: 2 to 64 segments, a multiple of the segment size. `0`: regions of one `malloc`'d segment. |
| `io.netty.allocator.pagestore.heapSegmentSize` | segment size minus 64 KiB | Segment size of the heap allocator: 3 to 64 slices, rounded down to whole slices. |
| `io.netty.allocator.pagestore.segmentPurgeDelay` | 4000 (ms) | How long a free slice stays free before a purge. Clamped to 10 to 600000. |
| `io.netty.allocator.pagestore.lowMemory` | `true` if the max heap is at most 512 MiB | Low-memory mode, see below. |
| `io.netty.allocator.pagestore.disableThreadLocalMagazinesOnLowMemory` | `true` | `true`: in low-memory mode no thread has a heap of its own. `false` keeps them. |
| `io.netty.allocator.pagestore.useCachedMagazinesForNonEventLoopThreads` | `false` | Threads that are not event loop threads also get a heap of their own. |
| `io.netty.allocator.pagestore.chunkPurgeInterval` | `4` (minimum 1) | How often, in chunks' worth of allocations, a size-class magazine applies the notes left by other threads. |
| `io.netty.allocator.pagestore.magazineBufferQueueCapacity` | `1024` (minimum 2) | How many `AdaptiveByteBuf` objects a stripe keeps for reuse. Pools the objects only, not their memory. |

**mmap (opt-in) and native access.** With `-Dio.netty.allocator.pagestore.mmap=true`, direct regions are `mmap`'d and
idle slices are purged with `madvise`. This needs Java 23 or later, Linux on x86_64 or aarch64, native access for the
module (`--enable-native-access=ALL-UNNAMED` on the class path, `--enable-native-access=io.netty.incubator.allocator`
on the module path) and a non-zero `segmentRegionSize`. When any of these is missing the allocator uses `malloc`'d
one-segment regions and logs the reason at DEBUG. It is never linked inside a GraalVM native image. At startup it logs
a WARN on a Linux kernel older than 6.17, where `madvise(MADV_DONTNEED)` holds the process-wide `mmap_lock` (it names
Linux commit a6fde7add78d; a kernel with a backport is not affected). Idle mapped slices are purged, but a region stays
mapped until the allocator is garbage-collected: one that lives as long as the JVM, as `ByteBufAllocator.DEFAULT` does,
keeps the address space of the most regions it ever held.

Mapped slices are charged to Netty's direct memory counter when it is enabled. With the counter disabled, as by
`-Dio.netty.maxDirectMemory=0`, neither Netty's nor the JDK's direct memory limit bounds mapped memory. The allocator
still purges and unmaps it itself, its metrics and the page-store JFR events stay available, and
`PlatformDependent.usedDirectMemory()` reports -1.

**Purge.** A freed span arms the purge. Once `segmentPurgeDelay` has passed, the next allocation that looks at the
clock runs one pass, as the only purger, which gives back at most 64 MiB and resumes where it stopped.
Two exceptions: a released run of 32 MiB or more is purged by its release, and an allocation that Netty's direct
memory limit refuses (or the JDK's, with `malloc`'d regions) first gives back everything the allocator holds free,
whatever the delay and with no 64 MiB bound (the empty chunks of its own heap and of every stripe it can lock, every
free slice, every idle region of one segment), then tries the charge once more.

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

Measured on one machine, one thread, buffers of 32 KiB and 256 KiB: 145 to 150 ns per buffer through `malloc`, 1.3 to
8.2 microseconds through `allocateDirect` (JDK 21) and 22 to 26 microseconds through an `Arena` (JDK 25), where a
pooled buffer took 53 to 187 ns. A heap one is a fresh `byte[]`, made as Netty's unpooled heap buffers make theirs:
zeroed by the JVM unless Netty can use `jdk.internal.misc.Unsafe.allocateUninitializedArray`, which does not zero it.

**JFR events.** Registered only when a Flight Recorder exists (`-Dio.netty.jfr.enabled=false` keeps Netty away from
`jdk.jfr`), and all disabled until a recording setting enables them. Category `Netty` / `Page Store`:
`io.netty.pagestore.AllocateBuffer`, `ReallocateBuffer`, `FreeBuffer`, `AllocateChunk`, `FreeChunk`, `PageStoreMap`,
`PageStoreUnmap`, `PageStorePurge`, `PageStoreReclaim` (a charge the direct memory limit refused, and what the
allocator gave back before trying it again), and `PageStoreState` (a periodic event, 1 s, with the address ranges of every
region's slices by state: claimed, free with memory, purged, never used).

**Other.** BlockHound integration (a service file in the jar) and GraalVM native-image configuration
(`META-INF/native-image/io.netty/netty-incubator-allocator/`).

**What a heap keeps.** A heap, a thread's own or a stripe, keeps the chunks that become empty, whatever their size
class, while their total stays within a fixed number of bytes, not configurable. A size class with more than a few chunks
queued gives back a chunk that empties even when the total has room. A chunk that empties and is not kept gives
its span back to the store on the release when it is made on the heap's owner thread or under its lock, and when the
owner next applies the releases of other threads otherwise. Chunks with buffers out never count toward the total, and the chunk a size
class allocates from stays. A size class that does not allocate through a whole decay interval gives up its current
chunk if that is empty, and the empty ones too. A heap gives up everything when it is closed. When the store reclaims
memory, the calling thread's own heap and the stripes whose lock is free give up their empty chunks; other threads'
heaps keep theirs.

## Known limitation

There is no idle timer and no thread of its own. Idle memory goes back only from allocation paths: a purge pass runs
when some thread allocates after the delay. An allocator that nothing allocates from keeps its idle memory until
something does.

A buffer that outlives the heap of the thread that allocated it and is never released keeps the purge running: one
pass over every segment per `segmentPurgeDelay`, while something allocates.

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
