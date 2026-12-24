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
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.PhantomReference;
import java.lang.ref.ReferenceQueue;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The finalizer of an allocator nothing refers to any more, with a buffer of it never released: its own execution
 * and JVM, as the buffer's memory is left allocated and a failure is a crash.
 */
class PageStoreFinalizerTest {
    /** The cap on collections, a failure only: the test ends when the finalized allocator has been collected. */
    private static final int MAX_COLLECTIONS = 1000;

    private final ReferenceQueue<Object> finalized = new ReferenceQueue<Object>();
    private PhantomReference<Object> allocatorRef;
    private final MockTicker ticker = Ticker.newMockTicker();
    /** Held by the test, as the global executor is by a static: only a task that stopped lets its store go. */
    private final PageStorePurgeTaskTest.ManualExecutor executor = new PageStorePurgeTaskTest.ManualExecutor(ticker);

    /** The finalizer must not give back memory a live buffer's view still uses. */
    @ParameterizedTest(name = "purge task {0}")
    @ValueSource(booleans = {false, true})
    void theFinalizerLeavesTheMemoryOfAnUnreleasedBufferMapped(boolean purgeWhenIdle) throws Exception {
        // the allocator's cleanup must not unmap memory a live buffer still uses
        assumeTrue(Boolean.getBoolean("pagestore.test.finalizerExecution"), "not the finalizer execution");
        assumeTrue(Files.exists(Paths.get("/proc/self/maps")), "no /proc/self/maps");
        assumeTrue(PlatformDependent.hasDirectByteBufferAddress(ByteBuffer.allocateDirect(1)),
                "the memory is looked up by its address");
        long[] address = new long[1];
        ByteBuffer view = viewOfAnUnreleasedBuffer(address, purgeWhenIdle);
        boolean collected = false;
        for (int i = 0; i < MAX_COLLECTIONS && !collected; i++) {
            // the finalizer's own releases can queue the task once more: it holds the store until it ran
            executor.runUntilStopped();
            System.gc();
            System.runFinalization();
            collected = finalized.poll() != null;
        }
        assertTrue(collected, "the allocator was never collected");
        assertTrue(mapped(address[0]), "the buffer's memory is no longer mapped");
        assertEquals(42, view.getLong(0));
        view.putLong(0, 43);
        assertEquals(43, view.getLong(0));
    }

    private ByteBuffer viewOfAnUnreleasedBuffer(long[] address, boolean purgeWhenIdle) throws Exception {
        AdaptiveByteBufAllocator alloc = new AdaptiveByteBufAllocator(true, false, PageStoreConfig.directDefaults(),
                PageStoreConfig.heapDefaults(), PageStoreAllocators.mmapWhereLinked(), ticker,
                purgeWhenIdle ? executor : null);
        AdaptivePoolingAllocator direct = PageStoreAllocators.directAllocator(alloc);
        allocatorRef = new PhantomReference<Object>(direct, finalized);
        // untracked: a leak detector would report the buffer this test leaves on purpose
        ByteBuf buf = direct.allocate(1024, Integer.MAX_VALUE);
        buf.setLong(0, 42);
        address[0] = buf.memoryAddress();
        assertEquals(purgeWhenIdle, executor.isScheduled());
        executor.runUntilStopped();
        return buf.nioBuffer(0, 8);
    }

    private static boolean mapped(long address) throws Exception {
        for (String line : Files.readAllLines(Paths.get("/proc/self/maps"))) {
            String[] range = line.substring(0, line.indexOf(' ')).split("-");
            if (Long.compareUnsigned(Long.parseUnsignedLong(range[0], 16), address) <= 0
                    && Long.compareUnsigned(address, Long.parseUnsignedLong(range[1], 16)) < 0) {
                return true;
            }
        }
        return false;
    }
}
