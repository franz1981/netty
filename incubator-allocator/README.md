# netty-incubator-allocator

An opt-in `ByteBuf` allocator for Netty that frees memory your application no longer uses.

Try it if your application runs out of direct memory, or keeps holding a lot of it after a burst of traffic.

**Incubating:** names, settings and defaults can change in any release, bugfix releases included.

## How to enable it

1. Add `io.netty:netty-incubator-allocator`, in the same version as your other Netty jars.
2. Start Java with:
   ```
   -Dio.netty.allocator.type=pagestore
   -Dio.netty.allocator.pagestore.purgeWhenIdle=true
   ```
   On Java 9 to 24, add these two as well. Without them, threads can wait for seconds when direct memory runs out:
   ```
   --add-opens=java.base/java.nio=ALL-UNNAMED
   -Dio.netty.tryReflectionSetAccessible=true
   ```
   On the module path, also add `--add-modules io.netty.incubator.allocator`, and open `java.nio` to `io.netty.common`.
3. Print `ByteBufAllocator.DEFAULT.getClass()`. It must be `io.netty.incubator.allocator.AdaptiveByteBufAllocator`, the
   class of this allocator. If the module is missing, Netty logs a warning and uses its normal allocator.

The direct memory it holds. With the settings above, it should start to fall within about 20 seconds
after a burst:
```java
((ByteBufAllocatorMetricProvider) ByteBufAllocator.DEFAULT).metric().usedDirectMemory()
```

## Settings

| Setting | Default | What it does | What it costs |
|---|---|---|---|
| `io.netty.allocator.pagestore.purgeDelay` | 16000 (ms) | Unused memory is freed within about this time, some of it already after a quarter of it. A large burst can take longer. | Lower: more work when the next burst comes. Higher: more memory held between bursts. |
| `io.netty.allocator.pagestore.purgeWhenIdle` | `false` | `true`: memory is also freed while your application allocates nothing. `false`: only while it allocates. | A background timer, and a cleanup on each event loop that used memory. |
| `io.netty.allocator.pagestore.mmap` | `false` | `true`: also frees the unused parts of a direct memory block that is still in use. | Ignored without Linux on x86_64 or aarch64, Java 23 or later and `--enable-native-access=ALL-UNNAMED` (on the module path: `=io.netty.incubator.allocator`). If Linux refuses an `mmap` call, all later memory blocks do without it and nothing is logged; earlier blocks keep it. |

## Known limits

- The threads that allocate also free the unused memory, event loops included. This can take several milliseconds at
  a time.
- If threads release each other's buffers, it can run out of direct memory sooner than Netty's normal allocator.
- Memory comes in blocks of up to 4 MiB. Without `mmap`, a block is freed only when no buffer in it is in use.
- With a maximum Java heap of 512 MiB or less, most buffers above about 16 KiB are not pooled.
- With event loops that Netty suspends when idle (auto-scaling), `purgeWhenIdle` can delay that or wake them up.
- With `mmap` on Linux before 6.17, freeing memory can briefly block other threads that map or free memory.

Many design ideas come from [mimalloc](https://www.microsoft.com/en-us/research/publication/mimalloc-free-list-sharding-in-action/).
