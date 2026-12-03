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
import io.netty.incubator.allocator.PageStoreAllocators.Geometry;
import io.netty.util.concurrent.MockTicker;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;

import static io.netty.incubator.allocator.BufferChecks.stamp;
import static io.netty.incubator.allocator.BufferChecks.verify;
import static io.netty.incubator.allocator.PageStoreAllocators.keepEmptyChunks;
import static io.netty.incubator.allocator.PageStoreAllocators.newAllocator;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The JDK's own direct memory limit ({@code -XX:MaxDirectMemorySize}) against the allocator, in the execution where it
 * is the only one: Netty's counter is off ({@code -Dio.netty.maxDirectMemory=0}), so a direct buffer that
 * {@code ByteBuffer.allocateDirect} cannot reserve throws the JDK's {@link OutOfMemoryError}. It runs in that
 * execution only ({@code pagestore.test.jdkDirectLimit}), and only where the JDK reserves the allocator's memory,
 * which it checks itself.
 */
@Isolated("Fills the JDK's direct memory limit, which concurrent allocations would hit")
final class JdkDirectMemoryLimitTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();
    private final MockTicker ticker = Ticker.newMockTicker();

    /**
     * A buffer above a segment that the JDK's limit refuses is served after the store gave back the one-segment regions
     * nothing uses, which the JDK had reserved: the empty chunks the stripe keeps queued, and the regions they pin.
     * Without that the JDK's error reaches the caller.
     */
    @Test
    void aChargeTheJdkLimitRefusesGivesBackTheSegmentsNothingUses() {
        assumeTrue(Boolean.getBoolean("pagestore.test.jdkDirectLimit"), "not the JDK-limit execution");
        assumeTrue(PlatformDependent.usedDirectMemory() < 0, "Netty's direct memory counter is on");
        long limit = Long.getLong("pagestore.test.jdkDirectLimitBytes");
        BufferPoolMXBean direct = null;
        for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
            if (pool.getName().equals("direct")) {
                direct = pool;
            }
        }
        assumeTrue(direct != null, "the JDK has no direct buffer pool");
        AdaptiveByteBufAllocator alloc = newAllocator(closer, ticker, Geometry.DEFAULTS, null);
        int segment = Geometry.DEFAULTS.direct.segmentSize;
        long before = direct.getTotalCapacity();
        ByteBuf probe = alloc.directBuffer(segment + 1);
        long reserved = direct.getTotalCapacity() - before;
        probe.release();
        assumeTrue(reserved >= segment + 1, "the JDK does not reserve this allocator's direct memory on this JDK");
        keepEmptyChunks(alloc);
        // Half a segment of room: a buffer of a segment and a byte is refused until the regions the empty chunks pin,
        // one segment each, are given back.
        ByteBuffer filler = ByteBuffer.allocateDirect((int) (limit - direct.getTotalCapacity() - segment / 2));
        assertTrue(limit - direct.getTotalCapacity() < segment + 1, "the JDK would serve the buffer without a reclaim");
        try {
            ByteBuf served = allocateOrFailJdk(alloc, segment + 1);
            stamp(served, 1);
            verify(served, 1);
            served.release();
        } finally {
            PlatformDependent.freeDirectBuffer(filler);
            alloc.close();
        }
    }

    /** The buffer, or an {@link AssertionError}: an {@link OutOfMemoryError} would end the whole JUnit run. */
    private static ByteBuf allocateOrFailJdk(AdaptiveByteBufAllocator alloc, int size) {
        try {
            return alloc.directBuffer(size);
        } catch (OutOfMemoryError e) {
            throw new AssertionError("the JDK's limit refused a charge while the store held free memory", e);
        }
    }
}
