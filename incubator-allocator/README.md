# netty-incubator-allocator

An opt-in `ByteBuf` allocator for Netty that frees memory your application no longer uses.

Try it if your application runs out of direct memory, or keeps holding a lot of it after a burst of traffic.

**Incubating:** names, settings and defaults can change in any release, bugfix releases included.

## How to enable it

1. Add `io.netty:netty-incubator-allocator`, in the same version as your other Netty jars.
2. Start Java with:
   ```
   -Dio.netty.allocator.type=pagestore
   --enable-native-access=ALL-UNNAMED
   ```
   Leave the second one out on Java 22 or older. On Linux it lets the allocator use `mmap`, a way to request memory
   directly from Linux. The allocator can then give more unused memory back.
3. On Java 9 to 24, or with `--sun-misc-unsafe-memory-access=allow`, add these two as well. Without them, threads can
   wait for seconds when direct memory runs out:
   ```
   --add-opens=java.base/java.nio=ALL-UNNAMED
   -Dio.netty.tryReflectionSetAccessible=true
   ```
4. Only if you run Netty on the module path (`--module-path`): also add `--add-modules io.netty.incubator.allocator`,
   and replace `ALL-UNNAMED` by `io.netty.incubator.allocator` in step 2 and by `io.netty.common` in step 3.
5. Print `ByteBufAllocator.DEFAULT.getClass()`. It must be `io.netty.incubator.allocator.AdaptiveByteBufAllocator`, the
   class of this allocator. If the module is missing, Netty logs a warning and uses its normal allocator.

The call below returns how much direct memory the allocator holds. With the settings above, the number should start to
fall within about 20 seconds after a burst:
```java
((ByteBufAllocatorMetricProvider) ByteBufAllocator.DEFAULT).metric().usedDirectMemory()
```

## Settings

| Setting | Default | What it does | What it costs |
|---|---|---|---|
| `io.netty.allocator.pagestore.purgeDelay` | 16000 (ms) | About how long unused memory is kept. Some of it is freed earlier; after a large burst it can take longer. Allowed: 1000 to 600000. | Lower: more work when the next burst comes, and the background thread runs more often. Higher: more memory held between bursts. |
| `io.netty.allocator.pagestore.purgeWhenIdle` | `true` | `true`: memory is also freed while your application allocates nothing. `false`: only while it allocates. | A background thread, and an extra task on each event loop that used memory. |
| `io.netty.allocator.pagestore.backgroundPurge` | `false` | `false`: the threads that allocate buffers free unused memory too. `true`: they leave it to the background thread of `purgeWhenIdle`. Ignored if `purgeWhenIdle` is `false`. | `true`: unused memory waits until that one thread gets to run. |
| `io.netty.allocator.pagestore.mmap` | `true` | `true`: requests direct memory directly from Linux, so more of it can be given back. Ignored unless you run Linux (x86_64 or aarch64), Java 23 or later and the second flag of step 2. The debug log of `io.netty.incubator.allocator` says if it is used. | Can be slower in some cases, see Known limits. |

## Known limits

**For everyone**

- The threads that allocate buffers also free unused memory, event loops included. This can take several milliseconds
  at a time. With `backgroundPurge` set to `true`, the background thread does this instead. A thread still frees memory
  itself when it releases a buffer that got memory of its own, such as a very large one (see below), when direct memory
  runs out, or while the background thread cannot be started. When direct memory runs out, it frees all unused memory
  at once, which can take longer (not tested).
- If buffers are often released by another thread than the one that allocated them, direct memory can run out sooner
  than with Netty's normal allocator. If that happens, set a larger `-XX:MaxDirectMemorySize`, or a larger
  `-Dio.netty.maxDirectMemory` if you use that one.

**If you use direct buffers of about 32 MiB or more**

- Their memory goes back to the operating system at every release, so writing to a new one takes longer. Releasing one
  can block that thread, even an event loop, for milliseconds, or tens of milliseconds for very large ones. Other
  threads that request or free memory at that moment may have to wait too. If you can, keep such a buffer and use it
  again instead of releasing it.
- With `mmap`, the allocator asks Linux for huge pages (larger blocks of memory) for them, which can make writing and
  releasing them much faster. Linux gives none if `/sys/kernel/mm/transparent_hugepage/enabled` shows `[never]`. The
  price: a buffer you write only in small, scattered parts can take up its full size in memory.

**If your maximum Java heap is 512 MiB or less** (without `-Xmx`, also in containers with up to 2 GiB of memory)

- With `mmap`, direct buffers of about 256 KiB to 1 MiB can be several times slower when many threads, such as 16, use
  them at once, but the process stays smaller. If speed matters more to you, set `mmap` to `false`.

**With `mmap`** (Linux, Java 23 or later, started with `--enable-native-access`)

- On Linux before 6.17 (see `uname -r`), threads that request, free or first use memory can briefly wait while the
  allocator gives memory back. If you see new latency spikes, try setting `mmap` to `false` (not tested), unless they
  come from buffers of about 32 MiB or more.
- If `/sys/kernel/mm/transparent_hugepage/enabled` shows `[always]`, buffers smaller than about 32 MiB can be slower,
  mostly in a burst right after memory was freed (not tested). If speed matters more to you than memory, set `mmap` to
  `false`.
- The process keeps address space after the memory in it went back, so its virtual size (`VIRT` in `top`) stays high.
  This is not memory in use. It matters only where virtual memory is limited, for example with `ulimit -v` (not
  tested).

**Without `mmap`**

- One buffer still in use can keep up to 4 MiB of memory from being freed.
- The process can stay large even after `usedDirectMemory()` fell: the C library of the system (glibc on most
  Linux systems) may keep the memory.

**If you use one of these**

- `AutoScalingEventExecutorChooserFactory`, which suspends idle event loops: `purgeWhenIdle` can delay the suspension or
  wake a suspended loop. Set it to `false` to avoid that.
- `-Dio.netty.maxDirectMemory=0`: with `mmap`, nothing limits how much direct memory is taken, not even
  `-XX:MaxDirectMemorySize`.
- A GraalVM native image: `mmap` is not used. On Java 25, build the image with `-H:+SharedArenaSupport`, or only the
  garbage collector frees direct memory.

How it works inside, for contributors and AI agents: [ARCHITECTURE.md](ARCHITECTURE.md).

Many design ideas come from [mimalloc](https://www.microsoft.com/en-us/research/publication/mimalloc-free-list-sharding-in-action/).
