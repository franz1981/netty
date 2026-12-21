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

/**
 * Decodes the interior of a contiguous block. Stops at an element boundary so the
 * streaming decoder can handle the tail, partial input and uncommon tag formats.
 */
final class SnappyBlockDecoder {
    // A one-byte tag, up to seven literal bytes, then a four-byte tag load.
    private static final int MIN_INPUT = 1 + 7 + 4;
    // A short literal and at least one full word for the following copy.
    private static final int MIN_OUTPUT = 7 + 8;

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
                in != out && !out.isReadOnly() && in.isContiguous() && out.isContiguous();
    }

    static int decode(ByteBuf in, ByteBuf out, int length) {
        int ip = in.readerIndex();
        int base = out.writerIndex();
        int op = base;
        int end = in.writerIndex();
        while (ip <= end - MIN_INPUT && op - base <= length - MIN_OUTPUT) {
            long indices = decodeShortLiteralsAndCopies(in, ip, out, op, base, end, length);
            ip = (int) (indices >>> 32);
            op = (int) indices;
            // A complemented cursor requests a fresh fast-path guard. A nonnegative
            // cursor points to a literal, a fallback element or the tail.
            if (ip < 0) {
                ip = ~ip;
                continue;
            }
            if (ip > end - MIN_INPUT || op - base > length - MIN_OUTPUT) {
                break;
            }

            // Only longer literals can resume here. Leave unsupported or invalid copies to Snappy.
            int word = in.getIntLE(ip);
            int tag = word & 0xff;
            if ((tag & 3) != 0) {
                break;
            }
            int literal = 1 + (tag >>> 2);
            int data = ip + 1;
            if (literal > 60) {
                int extra = literal - 60;
                if (extra > 2) {
                    break;
                }
                data += extra;
                literal = 1 + (word >>> 8 & (extra == 1 ? 0xff : 0xffff));
            }
            if (literal > end - data || literal > length - (op - base)) {
                break;
            }
            in.getBytes(data, out, op, literal);
            ip = data + literal;
            op += literal;
        }
        in.readerIndex(ip);
        out.writerIndex(op);
        return op - base;
    }

    // Keep the variable-length literal handling out of the inner loop. Return both local
    // cursors in one long so we only publish the ByteBuf indices at the end of the block.
    private static long decodeShortLiteralsAndCopies(ByteBuf in, int ip, ByteBuf out, int op,
                                                     int base, int end, int length) {
        do {
            long header = in.getLongLE(ip);
            int word = (int) header;
            int tag = word & 0xff;
            if ((tag & 3) == 0) {
                int literal = 1 + (tag >>> 2);
                if (literal > 7) {
                    break;
                }
                // The extra bytes of this store are inside the reserved output.
                out.setLongLE(op, header >>> 8);
                op += literal;
                ip += literal + 1;
                // COPY_1 and COPY_2 need at most three bytes including the tag.
                // After a literal of up to four bytes they are already in the header.
                word = literal <= 4 ? (int) (header >>> ((literal + 1) << 3)) : in.getIntLE(ip);
                tag = word & 0xff;
                if ((tag & 3) == 0) {
                    continue;
                }
            }

            int entry = COPY[tag];
            int count = entry & 0xff;
            int offset = (word >>> 8 & entry >>> 16) + (entry & 0x700);
            if (offset == 0 || offset > op - base || count > length - (op - base)) {
                break;
            }
            ip += 1 + (tag & 3);
            if (count <= 8 && offset >= 8) {
                out.setLongLE(op, out.getLongLE(op - offset));
            } else if (offset >= 8 && offset >= count) {
                // A disjoint longer copy takes a single transfer. Keep the loop
                // live for this common path and exit only for expansion.
                out.getBytes(op - offset, out, op, count);
            } else {
                // Finish this copy without keeping the inner loop live across the transfer.
                return finishCopy(out, ip, op, offset, count);
            }
            op += count;
        } while (ip <= end - MIN_INPUT && op - base <= length - MIN_OUTPUT);
        return (long) ip << 32 | op;
    }

    private static long finishCopy(ByteBuf out, int ip, int op, int offset, int count) {
        if (offset < 8) {
            repeat(out, op, offset, count);
        } else {
            copy(out, op, offset, count);
        }
        return (long) ~ip << 32 | (op + count);
    }

    private static void repeat(ByteBuf out, int op, int offset, int count) {
        if (offset == 1) {
            long pattern = out.getUnsignedByte(op - 1) * 0x0101010101010101L;
            int last = Math.max(0, count - 8);
            for (int i = 0; i < last; i += 8) {
                out.setLongLE(op + i, pattern);
            }
            out.setLongLE(op + last, pattern);
            return;
        }
        for (int i = 0; i < count; i++) {
            out.setByte(op + i, out.getByte(op + i - offset));
        }
    }

    private static void copy(ByteBuf out, int op, int offset, int count) {
        int src = op - offset;
        // A back-reference can extend into the bytes it produces. After each full
        // period the same bytes can be reused.
        while (count > offset) {
            out.getBytes(src, out, op, offset);
            op += offset;
            count -= offset;
        }
        out.getBytes(src, out, op, count);
    }
}
