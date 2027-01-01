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
   Leave `--enable-native-access` out on Java 22 or older. On Linux it lets the allocator use `mmap`, a way to request
   memory directly from Linux. The allocator can then give more unused memory back.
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

## What to expect

- **Steady traffic is the fast case.** New buffers mostly take memory that earlier ones released. If your maximum Java
  heap is 512 MiB or less (without `-Xmx`, also in containers with up to 2 GiB of memory), this is mainly true for
  buffers up to about 16 KiB.
- **A burst after a quiet time can be slower.** Memory that nobody used for a while went back to the operating system.
  Getting it again takes time, above all the first write to it. You notice it most when one thread fills a lot of
  memory.
- **Your threads help to free memory.** The threads that allocate buffers, event loops included, also free unused
  memory, in small steps. A background thread does it too, also while your application is idle.
- **Reaching the direct memory limit is slow.** The thread that needs more memory first frees all the unused memory it
  can get. Set the limit, for example `-XX:MaxDirectMemorySize`, higher than your bursts need.
- **With `mmap`, direct buffers smaller than about 32 MiB normally use small memory pages.** So unused memory can go
  back in small pieces. The price: slower than with huge pages, much when filling new memory, somewhat when a lot is in
  use.
- **Direct buffers of about 32 MiB or more are not kept for reuse; without `mmap`, none above 4 MiB.** A new one usually
  needs new memory. Releasing one can block that thread, even an event loop, for milliseconds, and other threads that
  request or free memory may have to wait too. If you can, keep such a buffer and use it again. With `mmap`, a buffer of
  about 32 MiB or more that you write only in scattered parts can still take up its full size.

## If something looks wrong

| What you see | What to do |
|---|---|
| The first requests after a quiet time are too slow, and you have memory to spare | Set `purgeDelay` to more than four times the quiet time: some memory goes back after a quarter of `purgeDelay`. The largest value covers a quiet time of 2.5 minutes. |
| New latency spikes on Linux before 6.17 (see `uname -r`), mostly after a large burst | There, other threads can have to wait while memory goes back. Use a newer Linux. If you cannot, try setting `mmap` to `false` (untested); the process can then stay larger. If the spikes come from buffers of about 32 MiB or more, keep and reuse those instead. |
| Direct memory runs out sooner than with Netty's normal allocator | This can happen if buffers are often released by another thread than the one that allocated them. Set a larger `-XX:MaxDirectMemorySize`, or a larger `-Dio.netty.maxDirectMemory` if you use that one. Your machine or container must have room for it. |
| `usedDirectMemory()` stays high although most buffers were released | Look for buffers that stay in use for a long time: each keeps memory around it from being freed. With `mmap`, a buffer up to 7 KiB keeps only 64 KiB. In all other cases it can be up to 4 MiB. |
| `usedDirectMemory()` fell, but the process is still large | If only `VIRT` in `top` is high, ignore it: this is not memory in use. If `RES` is high and `mmap` is not used, the C library of the system may keep the memory: use `mmap` if you can. |
| Direct buffers of about 256 KiB to 1 MiB are slow when many threads use them at once, and your maximum Java heap is 512 MiB or less | Set `mmap` to `false`. The process then gets larger. |
| `AutoScalingEventExecutorChooserFactory` does not suspend idle event loops, or they wake up again | Set `purgeWhenIdle` to `false`. Unused memory then goes back only while your application allocates buffers, and more slowly. |

Two cases you would not notice by yourself:

- **`-Dio.netty.maxDirectMemory=0`:** with `mmap`, nothing limits how much direct memory is taken, not even
  `-XX:MaxDirectMemorySize`. Set a limit instead.
- **GraalVM native image:** `mmap` is not used. On Java 25, build the image with `-H:+SharedArenaSupport`, or only the
  garbage collector frees direct memory.

## Settings

Set them with `-D`, for example `-Dio.netty.allocator.pagestore.purgeDelay=60000`.

| Setting `io.netty.allocator.pagestore.` | Default | What it does |
|---|---|---|
| `purgeDelay` | 16000 | About how many milliseconds unused memory is kept: some only a quarter of that, some longer. Lower: less memory held, but more bursts are slow at the start. Higher: more memory held, fewer slow bursts. Allowed: 1000 to 600000. |
| `purgeWhenIdle` | `true` | `true`: a background thread also frees unused memory, even while your application allocates nothing. `false`: unused memory goes back only while your application allocates buffers, and more slowly. |
| `mmap` | `true` | `true`: takes direct memory directly from Linux. Needs Linux (x86_64 or aarch64), Java 23 or later and `--enable-native-access` (see step 2), else it is ignored. `false`: less unused memory goes back, and only in large blocks. The debug log of `io.netty.incubator.allocator` says if `mmap` is used. |

How it works inside, for contributors and AI agents: [ARCHITECTURE.md](ARCHITECTURE.md).

Many design ideas come from [mimalloc](https://www.microsoft.com/en-us/research/publication/mimalloc-free-list-sharding-in-action/).
