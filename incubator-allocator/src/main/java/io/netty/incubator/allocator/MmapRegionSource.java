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

import io.netty.buffer.AbstractByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.internal.CleanableDirectBuffer;
import io.netty.util.internal.SystemPropertyUtil;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.nio.ByteBuffer;

/**
 * Regions of a direct {@link PageStore}: anonymous {@code mmap(2)}s aligned by trimming, purged in parts with
 * {@code madvise(MADV_DONTNEED)} (a purged range reads zero). No lock of its own: the store serialises mapping and
 * unmapping under its lock, and each purging thread purges memory it holds. Built on {@link LinuxMmapLinker}, via
 * FFM and not {@code sun.misc.Unsafe}. Mappings are not charged to the direct memory counter; the store charges the
 * slices it commits, when the counter is enabled.
 */
class MmapRegionSource {
    private static final InternalLogger logger = InternalLoggerFactory.getInstance(MmapRegionSource.class);

    static boolean isAvailable() {
        return LinuxMmapLinker.isAvailable();
    }

    private final ByteBufAllocator allocator;

    MmapRegionSource(ByteBufAllocator allocator) {
        this.allocator = allocator;
    }

    /** Once per JVM, a warning only: before Linux 6.17 {@code MADV_DONTNEED} read-locks the whole {@code mmap_lock}. */
    static void warnIfKernelPredates617() {
        KernelCheck.run();
    }

    private static final class KernelCheck {
        static {
            check();
        }

        // loading the class does the check
        static void run() {
        }

        private static void check() {
            String release = SystemPropertyUtil.get("os.version");
            if (release == null) {
                logger.debug("Kernel version unknown");
                return;
            }
            String[] parts = release.split("[^0-9]+", 3);
            if (parts.length < 2) {
                logger.debug("Cannot parse kernel version '{}'", release);
                return;
            }
            try {
                int major = Integer.parseInt(parts[0]);
                int minor = Integer.parseInt(parts[1]);
                if (major < 6 || major == 6 && minor < 17) {
                    logger.warn("Linux kernel {} predates 6.17: madvise(MADV_DONTNEED) on page-store mmap regions "
                            + "(io.netty.allocator.pagestore.mmap) holds the process-wide mmap_lock, so other "
                            + "threads' mmap/munmap wait while it runs; a kernel with a backport of a6fde7add78d "
                            + "is not affected", release);
                }
            } catch (NumberFormatException e) {
                logger.debug("Cannot parse kernel version '{}'", release);
            }
        }
    }

    /**
     * Maps {@code size + alignment} bytes, then unmaps the head and tail around the first multiple of
     * {@code alignment}: three system calls, no memory touched. The result is a {@link Roots} direct root; releasing
     * it unmaps the region.
     */
    AbstractByteBuf allocateRegion(int size, int alignment) {
        if (!isAvailable()) {
            throw new UnsupportedOperationException("mmap(2) regions are not available");
        }
        if (size <= 0 || alignment < 0 || (alignment & alignment - 1) != 0) {
            throw new IllegalArgumentException("size: " + size + ", alignment: " + alignment);
        }
        long mapped = (long) size + alignment;
        long address = LinuxMmapLinker.mmap(mapped);
        long start = alignment == 0 ? address : address + alignment - 1 & -alignment;
        long head = start - address;
        long tail = mapped - head - size;
        if (head > 0) {
            try {
                LinuxMmapLinker.munmap(address, head);
            } catch (NativeCallException e) {
                unmapAfter(e, address, mapped);
                throw e;
            }
        }
        if (tail > 0) {
            try {
                LinuxMmapLinker.munmap(start + size, tail);
            } catch (NativeCallException e) {
                unmapAfter(e, start, size + tail);
                throw e;
            }
        }
        try {
            return Roots.direct(allocator, new Mapping(LinuxMmapLinker.wrap(start, size), start), size);
        } catch (Throwable t) {
            unmapAfter(t, start, size);
            throw t;
        }
    }

    /** After {@code failure}, unmaps what is left of a new mapping, or records in {@code failure} that it leaked. */
    private static void unmapAfter(Throwable failure, long address, long length) {
        try {
            LinuxMmapLinker.munmap(address, length);
        } catch (NativeCallException e) {
            failure.addSuppressed(new IllegalStateException(length + " bytes at 0x" + Long.toHexString(address)
                    + " stay mapped, leaked", e));
        }
    }

    /**
     * {@code madvise(MADV_DONTNEED)} on whole pages: the kernel rejects an unaligned start but rounds a partial
     * last page up, discarding the next page's data. One system call and one TLB shootdown round. The range reads
     * zero afterwards. It only read-locks the memory map, so other threads keep faulting pages of the region.
     */
    void purge(long address, int length) {
        LinuxMmapLinker.madviseDontNeed(address, length);
    }

    void unmap(long address, int length) {
        LinuxMmapLinker.munmap(address, length);
    }

    private final class Mapping implements CleanableDirectBuffer {
        private final ByteBuffer buffer;
        final long address;

        Mapping(ByteBuffer buffer, long address) {
            this.buffer = buffer;
            this.address = address;
        }

        @Override
        public ByteBuffer buffer() {
            return buffer;
        }

        @Override
        public void clean() {
            unmap(address, buffer.capacity());
        }

        @Override
        public boolean hasMemoryAddress() {
            return true;
        }

        @Override
        public long memoryAddress() {
            return address;
        }
    }
}
