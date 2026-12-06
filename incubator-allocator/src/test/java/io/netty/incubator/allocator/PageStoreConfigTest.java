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
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.netty.incubator.allocator.BufferChecks.releaseAll;
import static io.netty.incubator.allocator.PageStoreAllocators.assumePooled;
import static io.netty.incubator.allocator.PageStoreAllocators.pooledBuffers;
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
                PageStoreConfig.SEGMENT_SIZE_BYTES);
        assertEquals(Integer.getInteger("pagestore.test.expect.segmentRegionSize").intValue(),
                PageStoreConfig.SEGMENT_REGION_SIZE_BYTES);
        assertEquals(Integer.getInteger("pagestore.test.expect.heapSegmentSize").intValue(),
                PageStoreConfig.HEAP_SEGMENT_SIZE_BYTES);
    }

    @Test
    void thePurgeDelayIsKeptOrClamped() {
        long delay = TimeUnit.MILLISECONDS.toNanos(Long.getLong("pagestore.test.expect.purgeDelayMillis"));
        assertEquals(delay, PageStoreConfig.directDefaults().purgeDelayNanos);
        int segment = PageStoreConfig.SEGMENT_SIZE_BYTES;
        assumePooled(segment);
        AdaptiveByteBufAllocator alloc = closer.add(new AdaptiveByteBufAllocator(true, true,
                PageStoreConfig.directDefaults(), PageStoreConfig.heapDefaults(), null, ticker));
        ByteBuf live = alloc.directBuffer(segment);
        List<ByteBuf> idle = new ArrayList<ByteBuf>();
        try {
            for (int i = 0; i < 3; i++) {
                idle.add(alloc.directBuffer(segment));
            }
            long full = alloc.usedDirectMemory();
            releaseAll(idle);
            Runnable use = pooledBuffers(alloc, true);
            ticker.advance(delay / 2, TimeUnit.NANOSECONDS);
            use.run();
            assertEquals(full, alloc.usedDirectMemory(), "memory was given back before the purge delay");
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
