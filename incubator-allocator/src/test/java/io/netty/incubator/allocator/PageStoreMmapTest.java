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
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.FutureTask;

import static io.netty.incubator.allocator.PageStoreAllocators.directRegionsAreMapped;
import static io.netty.incubator.allocator.PageStoreAllocators.mmapWhereLinked;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The public constructor by default, with the mmap property false, and with no regions, in separate executions.
 * Also: mapped regions refuse huge pages.
 */
public class PageStoreMmapTest {
    @RegisterExtension
    final AllocatorCloser closer = new AllocatorCloser();

    static final Path SMAPS = Paths.get("/proc/self/smaps");
    private static final boolean NATIVE_ACCESS = Boolean.getBoolean("pagestore.test.nativeAccess")
            && "linux".equals(PlatformDependent.normalizedOs())
            && ("x86_64".equals(PlatformDependent.normalizedArch())
            || "aarch_64".equals(PlatformDependent.normalizedArch()));

    /** A region is then one segment, so a direct buffer above one has no run to take: freed with its release. */
    @Test
    void withoutMappedRegionsABufferAboveASegmentIsFreedWithItsRelease() {
        boolean turnedOff = "false".equals(System.getProperty("io.netty.allocator.pagestore.mmap"));
        assumeTrue(turnedOff || !directRegionsAreMapped(), "this execution has mapped regions");
        if (turnedOff && NATIVE_ACCESS) {
            assertTrue(LinuxMmapLinker.isAvailable(), "this execution has native access: mmap(2) would link");
        }
        AdaptiveByteBufAllocator allocator = closer.add(new AdaptiveByteBufAllocator(true, false));
        int size = PageStoreConfig.SEGMENT_SIZE_BYTES + 1;
        ByteBuf buf = allocator.directBuffer(size);
        assertTrue(allocator.usedDirectMemory() >= size);
        buf.release();
        assertEquals(0, allocator.usedDirectMemory());
    }

    /** It takes consecutive segments of a region, and they go back with the purge, not with the release. */
    @Test
    void withMappedRegionsABufferAboveASegmentStaysHeldUntilThePurge() {
        assumeTrue(PageStoreConfig.MMAP && PageStoreConfig.SEGMENT_REGION_SIZE_BYTES > 0,
                "this execution has no mapped regions");
        if (NATIVE_ACCESS) {
            assertTrue(LinuxMmapLinker.isAvailable(), "this execution has native access: mmap(2) must link");
        }
        assumeTrue(LinuxMmapLinker.isAvailable(), "mmap(2) regions are not available here");
        AdaptiveByteBufAllocator allocator = closer.add(new AdaptiveByteBufAllocator(true, false));
        int size = PageStoreConfig.SEGMENT_SIZE_BYTES + 1;
        ByteBuf buf = allocator.directBuffer(size);
        long held = allocator.usedDirectMemory();
        assertTrue(held >= size);
        buf.release();
        assertEquals(held, allocator.usedDirectMemory());
    }

    /** As in a container that forbids the call: one thread forbids it to itself, and the class loads anew. */
    @Test
    void whereMadviseIsForbiddenABufferAboveASegmentIsFreedWithItsRelease() throws Exception {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        assertTrue(usedAfterReleaseInAFreshClassLoader() > 0, "a fresh class loader maps no regions");
        // Only this thread is restricted, and those it starts, all of the new class loader.
        FutureTask<Long> task = new FutureTask<Long>(
                () -> Seccomp.forbidMadvise() ? usedAfterReleaseInAFreshClassLoader() : null);
        new Thread(task).start();
        Long used = task.get();
        assumeTrue(used != null, "prctl refuses a seccomp filter");
        assertEquals(0, used.longValue(), "used direct memory after the release, madvise forbidden");
    }

    /** {@code usedDirectMemory()} once a buffer above a segment is released. A new class loader links mmap(2) anew. */
    private static long usedAfterReleaseInAFreshClassLoader() throws Exception {
        String[] entries = System.getProperty("java.class.path").split(File.pathSeparator);
        URL[] classPath = new URL[entries.length];
        for (int i = 0; i < entries.length; i++) {
            classPath[i] = Paths.get(entries[i]).toUri().toURL();
        }
        try (URLClassLoader loader = new URLClassLoader(classPath, null)) {
            Class<?> type = loader.loadClass(AdaptiveByteBufAllocator.class.getName());
            Object allocator = type.getConstructor(boolean.class, boolean.class).newInstance(true, false);
            Method close = type.getDeclaredMethod("close");
            close.setAccessible(true);
            try {
                Object buf = type.getMethod("directBuffer", int.class)
                        .invoke(allocator, PageStoreConfig.SEGMENT_SIZE_BYTES + 1);
                loader.loadClass(ByteBuf.class.getName()).getMethod("release").invoke(buf);
                return (Long) type.getMethod("usedDirectMemory").invoke(allocator);
            } finally {
                close.invoke(allocator);
            }
        }
    }

    @Test
    void mappedRegionsRefuseHugePages() throws IOException {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        assumeTrue(Files.isDirectory(Paths.get("/sys/kernel/mm/transparent_hugepage")), "a kernel without huge pages");
        assumeTrue(Files.isReadable(SMAPS), "no readable /proc/self/smaps");
        AdaptiveByteBufAllocator allocator = PageStoreAllocators.newAllocator(closer, Ticker.newMockTicker(),
                PageStoreAllocators.Geometry.SMALL_REGIONS, mmapWhereLinked());
        // A whole region: two segments.
        ByteBuf buf = allocator.directBuffer(2 * PageStoreConfig.SEGMENT_SIZE_BYTES);
        try {
            assertTrue(everyMappingHas("nh", buf.memoryAddress(), buf.capacity()), "a mapping without the nh flag");
        } finally {
            buf.release();
        }
    }

    /** The kernel rejects an unaligned address, as one without huge pages rejects every address. */
    @Test
    void aKernelThatRejectsTheRefusalIsNoFailure() {
        assumeTrue(directRegionsAreMapped(), "mmap regions are not linked in this execution");
        LinuxMmapLinker.madviseNoHugePage(1, 1);
    }

    /**
     * Whether the range has mappings and each has {@code flag} in its {@code VmFlags}: {@code nh} once
     * {@code madvise(MADV_NOHUGEPAGE)} was accepted, {@code hg} once {@code MADV_HUGEPAGE} was,
     * {@code nr} for {@code MAP_NORESERVE}.
     */
    static boolean everyMappingHas(String flag, long address, long length) throws IOException {
        boolean inRange = false;
        boolean has = false;
        // A mapping is a "start-end ..." line followed by its fields, VmFlags the one read here.
        for (String line : Files.readAllLines(SMAPS, StandardCharsets.ISO_8859_1)) {
            String first = line.substring(0, line.indexOf(' '));
            int dash = first.indexOf('-');
            if (dash > 0) {
                long start = Long.parseUnsignedLong(first.substring(0, dash), 16);
                long end = Long.parseUnsignedLong(first.substring(dash + 1), 16);
                inRange = BufferChecks.overlaps(start, end - start, address, length);
            } else if (inRange && line.startsWith("VmFlags:")) {
                has = line.contains(" " + flag);
                if (!has) {
                    return false;
                }
            }
        }
        return has;
    }

    /** Apart, as it needs the FFM API: the test class loads without. */
    private static final class Seccomp {
        /** From now on {@code madvise} fails with EPERM on the calling thread; {@code false} if prctl refuses. */
        static boolean forbidMadvise() {
            int madvise = "x86_64".equals(PlatformDependent.normalizedArch()) ? 28 : 233;
            int size = PageStoreConfig.SLICE_SIZE_BYTES;
            long address = LinuxMmapLinker.mmap(size);
            try {
                ByteBuffer memory = LinuxMmapLinker.wrap(address, size).order(ByteOrder.nativeOrder());
                // Four struct sock_filter {u16 code; u8 jt, jf; u32 k}.
                instruction(memory, 0x20, 0, 0); // load the number of the system call
                instruction(memory, 0x15, 1, madvise); // if it is not madvise, skip one
                instruction(memory, 0x06, 0, 0x50001); // fail it with EPERM
                instruction(memory, 0x06, 0, 0x7fff0000); // allow it
                // struct sock_fprog {u16 len; struct sock_filter *filter}
                memory.putLong(32, 4).putLong(40, address);
                Linker linker = Linker.nativeLinker();
                MethodHandle prctl = linker.downcallHandle(linker.defaultLookup().findOrThrow("prctl"),
                        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG,
                                ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG));
                // PR_SET_NO_NEW_PRIVS, then PR_SET_SECCOMP with SECCOMP_MODE_FILTER.
                return (int) prctl.invokeExact(38, 1L, 0L, 0L, 0L) == 0
                        && (int) prctl.invokeExact(22, 2L, address + 32, 0L, 0L) == 0;
            } catch (Throwable t) {
                throw new AssertionError(t);
            } finally {
                LinuxMmapLinker.munmap(address, size);
            }
        }

        private static void instruction(ByteBuffer memory, int code, int jumpIfFalse, int k) {
            memory.putShort((short) code).put((byte) 0).put((byte) jumpIfFalse).putInt(k);
        }
    }
}
