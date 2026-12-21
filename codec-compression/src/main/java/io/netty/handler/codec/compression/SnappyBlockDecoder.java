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
package io.netty.handler.codec.compression;

import io.netty.buffer.ByteBuf;
import io.netty.util.internal.PlatformDependent;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Decodes the interior of a contiguous block. Stops at an element boundary so the
 * streaming decoder can handle the tail, partial input and uncommon tag formats.
 */
final class SnappyBlockDecoder {
    // One short literal, including its tag, followed by a four-byte tag load.
    private static final int MIN_INPUT = 1 + 16 + 4;
    // A short literal followed by the longest possible copy.
    private static final int MIN_OUTPUT = 16 + 64;

    // COPY_1 and COPY_2 share one lookup. Bits 0-7 hold the length, bits 8-10 the
    // high offset bits from COPY_1, and bits 16-31 mask the little-endian trailer.
    // COPY_4 produces offset zero, handing it back to the streaming decoder.
    private static final int[] COPY = new int[256];

    static {
        for (int tag = 0; tag < COPY.length; tag++) {
            if ((tag & 3) == 1) {
                COPY[tag] = 0xff0000 | (tag & 0xe0) << 3 | (4 + (tag >> 2 & 7));
            } else if ((tag & 3) == 2) {
                COPY[tag] = 0xffff0000 | (1 + (tag >> 2));
            }
        }
    }

    private SnappyBlockDecoder() { }

    static boolean canDecode(ByteBuf in, ByteBuf out, int length) {
        int remaining = in.readableBytes();
        // Leave incompressible blocks (typically one large literal) to ByteBuf.writeBytes.
        return remaining >= MIN_INPUT && remaining < length && length >= MIN_OUTPUT &&
                in != out && !out.isReadOnly() && in.isContiguous() && out.isContiguous() &&
                in.nioBufferCount() == 1 && out.nioBufferCount() == 1;
    }

    static int decode(ByteBuf in, ByteBuf out, int length) {
        // Both views have the same representation. Use cached NIO views for direct
        // and mixed buffers, and on runtimes without Netty's array view handles.
        Object src;
        Object dst;
        int source;
        int base;
        if (PlatformDependent.hasVarHandle() && in.hasArray() && out.hasArray()) {
            src = in.array();
            dst = out.array();
            source = in.arrayOffset() + in.readerIndex();
            base = out.arrayOffset() + out.writerIndex();
            // Pooled buffers often occupy distinct regions of the same array.
            if (src == dst && source < base + length && base < source + in.readableBytes()) {
                return 0;
            }
        } else {
            ByteBuffer input = in.internalNioBuffer(in.readerIndex(), in.readableBytes());
            ByteBuffer output = out.internalNioBuffer(out.writerIndex(), length);
            if (input == output || input.order() != output.order()) {
                return 0;
            }
            src = input;
            dst = output;
            source = input.position();
            base = output.position();
        }

        int inputEnd = source + in.readableBytes();
        int outputEnd = base + length;
        int ip = source;
        int op = base;
        // Fixed-width stores may cover part of the next element. They stay within
        // the preamble's reserved space. Publish only the bytes actually decoded.
        while (ip <= inputEnd - MIN_INPUT && op <= outputEnd - MIN_OUTPUT) {
            int word = readIntLE(src, ip);
            int tag = word & 0xff;
            if ((tag & 3) == 0) {
                int literal = 1 + (tag >> 2);
                if (literal > 16) {
                    int extra = 0;
                    if (literal > 60) {
                        extra = literal - 60;
                        if (extra > 2) {
                            break;
                        }
                        literal = 1 + (word >>> 8 & (extra == 1 ? 0xff : 0xffff));
                    }
                    if (literal > inputEnd - ip - 1 - extra || literal > outputEnd - op) {
                        break;
                    }
                    ip += 1 + extra;
                    copyLiteral(src, ip, dst, op, literal);
                    ip += literal;
                    op += literal;
                    continue;
                }
                copyLong(src, ip + 1, dst, op);
                copyLong(src, ip + 9, dst, op + 8);
                ip += 1 + literal;
                op += literal;

                // Encoders usually follow a literal with a copy. Decode it in this iteration.
                word = readIntLE(src, ip);
                tag = word & 0xff;
                if ((tag & 3) == 0) {
                    continue;
                }
            }

            int entry = COPY[tag];
            int count = entry & 0xff;
            int offset = (word >>> 8 & entry >>> 16) + (entry & 0x700);
            // Reject references before this block and handle short periods separately.
            if ((offset - 8 | op - base - offset) < 0) {
                if (offset == 0 || offset > op - base) {
                    break;
                }
                repeat(dst, op, offset, count);
            } else {
                // Forward, in order. Even overlapping copies are valid one word at a time.
                int index = op - offset;
                copyLong(dst, index, dst, op);
                copyLong(dst, index + 8, dst, op + 8);
                if (count > 16) {
                    for (int i = 16; i < 64; i += 8) {
                        copyLong(dst, index + i, dst, op + i);
                    }
                }
            }
            ip += 1 + (tag & 3);
            op += count;
        }
        in.skipBytes(ip - source);
        int written = op - base;
        out.writerIndex(out.writerIndex() + written);
        return written;
    }

    private static int readIntLE(Object src, int index) {
        if (src instanceof byte[]) {
            return ArrayAccess.readIntLE((byte[]) src, index);
        }
        ByteBuffer buffer = (ByteBuffer) src;
        int word = buffer.getInt(index);
        return buffer.order() == ByteOrder.LITTLE_ENDIAN ? word : Integer.reverseBytes(word);
    }

    private static void copyLong(Object src, int index, Object dst, int op) {
        if (src instanceof byte[]) {
            ArrayAccess.copyLong((byte[]) src, index, (byte[]) dst, op);
        } else {
            ((ByteBuffer) dst).putLong(op, ((ByteBuffer) src).getLong(index));
        }
    }

    private static void repeat(Object dst, int op, int offset, int count) {
        if (offset == 1) {
            byte value = dst instanceof byte[] ? ((byte[]) dst)[op - 1] : ((ByteBuffer) dst).get(op - 1);
            long pattern = (value & 0xffL) * 0x0101010101010101L;
            for (int i = 0; i < count; i += 8) {
                if (dst instanceof byte[]) {
                    ArrayAccess.writeLong((byte[]) dst, op + i, pattern);
                } else {
                    ((ByteBuffer) dst).putLong(op + i, pattern);
                }
            }
        } else {
            copyBytes(dst, op - offset, dst, op, count);
        }
    }

    private static void copyLiteral(Object src, int index, Object dst, int op, int count) {
        if (src instanceof byte[]) {
            System.arraycopy(src, index, dst, op, count);
        } else {
            int i = 0;
            for (; i <= count - 8; i += 8) {
                copyLong(src, index + i, dst, op + i);
            }
            copyBytes(src, index + i, dst, op + i, count - i);
        }
    }

    private static void copyBytes(Object src, int index, Object dst, int op, int count) {
        for (int i = 0; i < count; i++) {
            if (src instanceof byte[]) {
                ((byte[]) dst)[op + i] = ((byte[]) src)[index + i];
            } else {
                ((ByteBuffer) dst).put(op + i, ((ByteBuffer) src).get(index + i));
            }
        }
    }

    // Isolate signature-polymorphic calls from runtimes without VarHandle.
    private static final class ArrayAccess {
        static int readIntLE(byte[] src, int index) {
            return (int) PlatformDependent.intLeArrayView().get(src, index);
        }

        static void copyLong(byte[] src, int index, byte[] dst, int op) {
            writeLong(dst, op, (long) PlatformDependent.longLeArrayView().get(src, index));
        }

        static void writeLong(byte[] dst, int op, long value) {
            PlatformDependent.longLeArrayView().set(dst, op, value);
        }
    }
}
