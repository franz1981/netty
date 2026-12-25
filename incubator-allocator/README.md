# netty-incubator-allocator

An opt-in `ByteBuf` allocator for Netty that frees memory your application no longer uses.

Try it if your application runs out of direct memory, or keeps holding a lot of it after a burst of traffic.

**Incubating:** names, settings and defaults can change in any release, bugfix releases included.

## How to enable it

1. Add `io.netty:netty-incubator-allocator`, in the same version as your other Netty jars.
2. Start Java with:
   ```
   -Dio.netty.allocator.type=pagestore
   ```
   On Linux with Java 23 or later, also add `--enable-native-access=ALL-UNNAMED` (on the module path:
   `--enable-native-access=io.netty.incubator.allocator`). It lets the allocator use `mmap`, which frees more direct
   memory.
3. On Java 9 to 24, or with `--sun-misc-unsafe-memory-access=allow`, add these two as well. Without them, threads can
   wait for seconds when direct memory runs out:
   ```
   --add-opens=java.base/java.nio=ALL-UNNAMED
   -Dio.netty.tryReflectionSetAccessible=true
   ```
   On the module path, the first one is `--add-opens=java.base/java.nio=io.netty.common`.
4. On the module path, also add `--add-modules io.netty.incubator.allocator`.
5. Print `ByteBufAllocator.DEFAULT.getClass()`. It must be `io.netty.incubator.allocator.AdaptiveByteBufAllocator`, the
   class of this allocator. If the module is missing, Netty logs a warning and uses its normal allocator.

The call below returns how much direct memory it holds. With the settings above, the number should start to fall within
about 20 seconds after a burst:
```java
((ByteBufAllocatorMetricProvider) ByteBufAllocator.DEFAULT).metric().usedDirectMemory()
```
Without `mmap`, the process itself can still keep that memory (see Known limits).

## Settings

| Setting | Default | What it does | What it costs |
|---|---|---|---|
| `io.netty.allocator.pagestore.purgeDelay` | 16000 (ms) | About how long unused memory is kept. Some of it is freed earlier. After a large burst it can take longer. | Lower: more work when the next burst comes, and the background timer runs more often. Higher: more memory held between bursts. |
| `io.netty.allocator.pagestore.purgeWhenIdle` | `true` | `true`: memory is also freed while your application allocates nothing. `false`: only while it allocates. | A background timer, and an extra task on each event loop that used memory. |
| `io.netty.allocator.pagestore.mmap` | `true` | `true`: also frees the unused parts of a direct memory block that is still in use. | Needs Linux on x86_64 or aarch64, Java 23 or later and `--enable-native-access=ALL-UNNAMED` (on the module path: `=io.netty.incubator.allocator`); otherwise it is ignored. A short check at startup must also succeed, else the debug log says why. If Linux refuses an `mmap` call later, the memory is allocated without it and nothing is logged. |

## Known limits

- The threads that allocate also free the unused memory, event loops included. Freeing can take several milliseconds
  at a time.
- If threads release each other's buffers, it can run out of direct memory sooner than Netty's normal allocator.
- Memory comes in blocks of up to 4 MiB. Without `mmap`, a block is freed only when no buffer in it is in use,
  and the C library (glibc) can keep freed memory in the process.
- With a maximum Java heap (`-Xmx`) of 512 MiB or less, most buffers above about 16 KiB are not pooled.
- With event loops that Netty suspends when idle (auto-scaling), `purgeWhenIdle` can delay the
  suspension or wake a suspended loop. Set it to `false` to avoid that.
- In a GraalVM native image, `mmap` is not used, and on Java 25 direct memory is only freed if the image was built
  with `-H:+SharedArenaSupport`.
- With `-Dio.netty.maxDirectMemory=0`, nothing limits how much memory `mmap` takes.
- With `mmap` on Linux before 6.17, freeing memory can briefly block other threads that map or free memory.
  Set `mmap` to `false` to avoid that.
- With `mmap`, this allocator turns off transparent huge pages, a Linux speed feature, for its memory blocks: with
  them, memory use can grow again by itself after a burst. This matters where
  `/sys/kernel/mm/transparent_hugepage/enabled` shows `[always]`: buffers can be slower there, most of all in a burst
  right after memory was freed.
- With `mmap`, a buffer above 256 MiB (128 MiB if `-Xmx` is 512 MiB or less) asks for huge pages instead. It can fill
  faster, but even a one-byte write can take 2 MiB of memory instead of 4 KiB (on x86_64), so small writes spread over
  the whole buffer can make it take its full size.

Many design ideas come from [mimalloc](https://www.microsoft.com/en-us/research/publication/mimalloc-free-list-sharding-in-action/).
