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
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.PageStoreAllocators.assumePooled;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
import static io.netty.incubator.allocator.PageStoreAllocators.used;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** The size and delay properties are rounded and clamped, not rejected: each test-config execution sets its own. */
final class PageStoreConfigTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    @BeforeEach
    void inAConfigExecution() {
        assumeTrue(Boolean.getBoolean("pagestore.test.configExecution"), "runs in the test-config executions only");
    }

    @Test
    void sizePropertiesAreRoundedAndClamped() {
        assertEquals(Integer.getInteger("pagestore.test.expect.segmentSize").intValue(),
                PageStoreConfig.directDefaults().segmentSize);
        assertEquals(Integer.getInteger("pagestore.test.expect.segmentRegionSize").intValue(),
                PageStoreConfig.SEGMENT_REGION_SIZE_BYTES);
        assertEquals(Integer.getInteger("pagestore.test.expect.heapSegmentSize").intValue(),
                PageStoreConfig.heapDefaults().segmentSize);
    }

    /** The public constructor follows the property: the purge thread was started unless it is false. */
    @Test
    @Timeout(60)
    void thePurgeWhenIdlePropertyIsFollowed() {
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator());
        boolean wanted = !"false".equals(System.getProperty("io.netty.allocator.pagestore.purgeWhenIdle"));
        boolean runs;
        do {
            alloc.directBuffer(1024).release();
            runs = Thread.getAllStackTraces().keySet().stream()
                    .anyMatch(thread -> "netty-page-store-purge".equals(thread.getName()));
            // it ends by itself, so it can be missed
        } while (wanted && !runs && !Thread.interrupted());
        assertEquals(wanted, runs);
    }

    /** With a task that never gets to run: an allocation gives memory back unless both properties are true. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theBackgroundPurgePropertyIsFollowed(boolean direct) {
        PageStoreConfig config = direct ? PageStoreConfig.directDefaults() : PageStoreConfig.heapDefaults();
        int segment = config.segmentSize;
        assumePooled(segment);
        boolean task = !"false".equals(System.getProperty("io.netty.allocator.pagestore.purgeWhenIdle"));
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator(direct, true,
                PageStoreConfig.directDefaults(), PageStoreConfig.heapDefaults(), null, ticker,
                task ? waiting -> { } : null));
        List<ByteBuf> idle = new ArrayList<ByteBuf>();
        idle.add(alloc.buffer(segment));
        idle.add(alloc.buffer(segment));
        releaseAll(idle);
        ticker.advance(2 * config.idleDelayNanos, TimeUnit.NANOSECONDS);
        alloc.buffer(segment).release();
        boolean kept = task && Boolean.getBoolean("io.netty.allocator.pagestore.backgroundPurge");
        assertEquals(kept ? 2L * segment : segment, used(alloc));
    }

    /**
     * The property is the whole wait; a store's own delay is a quarter of it. Without a purge task allocations give
     * the memory back, whatever {@code backgroundPurge} is.
     */
    @Test
    void thePurgeDelayIsKeptOrClamped() {
        long delay = TimeUnit.MILLISECONDS.toNanos(Long.getLong("pagestore.test.expect.purgeDelayMillis"));
        assertEquals(delay / 4, PageStoreConfig.directDefaults().idleDelayNanos);
        assertEquals(delay / 4, PageStoreConfig.heapDefaults().idleDelayNanos);
        int segment = PageStoreConfig.directDefaults().segmentSize;
        assumePooled(segment);
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator(true, true,
                PageStoreConfig.directDefaults(), PageStoreConfig.heapDefaults(), null, ticker, null));
        ByteBuf live = alloc.directBuffer(segment);
        List<ByteBuf> idle = new ArrayList<ByteBuf>();
        try {
            for (int i = 0; i < 3; i++) {
                idle.add(alloc.directBuffer(segment));
            }
            long full = alloc.usedDirectMemory();
            releaseAll(idle);
            Runnable use = pooledBuffers(alloc, true);
            // half the store's delay
            ticker.advance(delay / 8, TimeUnit.NANOSECONDS);
            use.run();
            assertEquals(full, alloc.usedDirectMemory(), "memory was given back before the store's delay");
            // allocation and clock progress go on until the memory falls; the step ceiling only ends a failure
            for (int steps = 0; alloc.usedDirectMemory() >= full && steps < 1000; steps++) {
                ticker.advance(delay, TimeUnit.NANOSECONDS);
                use.run();
            }
            assertTrue(alloc.usedDirectMemory() < full, "the released memory was never given back");
        } finally {
            releaseAll(idle);
            live.release();
        }
    }
}
