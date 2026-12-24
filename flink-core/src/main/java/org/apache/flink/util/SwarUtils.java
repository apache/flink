/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.util;

import org.apache.flink.annotation.Internal;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Scans of byte ranges that test 8 bytes at once as one {@code long} (SIMD within a register), so
 * they don't depend on the JIT vectorizing a loop.
 */
@Internal
public final class SwarUtils {

    // Byte order doesn't matter for checking whether any byte of a word matches.
    private static final VarHandle LONG_VIEW =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());

    // Little-endian, so that the lowest match bit of a word is the first matching byte.
    private static final VarHandle LONG_VIEW_LE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private static final long ONES = 0x0101010101010101L;
    private static final long HIGH_BITS = 0x8080808080808080L;

    private SwarUtils() {}

    /** Whether {@code bytes[offset, offset + len)} contains only ASCII bytes. */
    public static boolean isAscii(byte[] bytes, int offset, int len) {
        return asciiPrefix(bytes, offset, len) == len;
    }

    /** The number of leading ASCII bytes of {@code bytes[offset, offset + len)}. */
    public static int asciiPrefix(byte[] bytes, int offset, int len) {
        int i = offset;
        final int end = offset + len;
        // four words per test: any high bit in any of them stops the run
        while (end - i >= 4 * Long.BYTES
                && ((readWord(bytes, i)
                                        | readWord(bytes, i + Long.BYTES)
                                        | readWord(bytes, i + 2 * Long.BYTES)
                                        | readWord(bytes, i + 3 * Long.BYTES))
                                & HIGH_BITS)
                        == 0) {
            i += 4 * Long.BYTES;
        }
        while (end - i >= Long.BYTES) {
            final long high = (long) LONG_VIEW_LE.get(bytes, i) & HIGH_BITS;
            if (high != 0) {
                // the lowest high bit is the first non-ASCII byte
                return i - offset + (Long.numberOfTrailingZeros(high) >>> 3);
            }
            i += Long.BYTES;
        }
        while (i < end && bytes[i] >= 0) {
            i++;
        }
        return i - offset;
    }

    /** The index of the first {@code b} in {@code bytes[from, end)}, or -1. */
    public static int indexOf(byte[] bytes, int from, int end, byte b) {
        int i = from;
        for (; end - i >= Long.BYTES; i += Long.BYTES) {
            final long found = hasByte((long) LONG_VIEW_LE.get(bytes, i), b);
            if (found != 0) {
                return i + (Long.numberOfTrailingZeros(found) >>> 3);
            }
        }
        for (; i < end; i++) {
            if (bytes[i] == b) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Whether {@code bytes[offset, offset + len)} contains {@code b1}, {@code b2} or a byte below
     * {@code lessThan}, comparing bytes unsigned.
     *
     * @param lessThan at most {@code 0x80}
     */
    public static boolean containsAnyOrLessThan(
            byte[] bytes, int offset, int len, byte b1, byte b2, int lessThan) {
        return containsLessThanOrAny(bytes, offset, len, true, b1, b2, lessThan);
    }

    /**
     * Whether {@code bytes[offset, offset + len)} contains a byte below {@code lessThan}, comparing
     * bytes unsigned.
     *
     * @param lessThan at most {@code 0x80}
     */
    public static boolean containsLessThan(byte[] bytes, int offset, int len, int lessThan) {
        return containsLessThanOrAny(bytes, offset, len, false, (byte) 0, (byte) 0, lessThan);
    }

    private static boolean containsLessThanOrAny(
            byte[] bytes, int offset, int len, boolean matchBytes, byte b1, byte b2, int lessThan) {
        int i = offset;
        final int end = offset + len;
        for (; end - i >= Long.BYTES; i += Long.BYTES) {
            final long word = readWord(bytes, i);
            long found = hasByteLessThan(word, lessThan);
            if (matchBytes) {
                found |= hasByte(word, b1) | hasByte(word, b2);
            }
            if (found != 0) {
                return true;
            }
        }
        for (; i < end; i++) {
            final byte b = bytes[i];
            if ((b & 0xFF) < lessThan || (matchBytes && (b == b1 || b == b2))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Copies {@code src[offset, offset + dst.length)} to {@code dst} in upper case, if all the
     * bytes are ASCII. {@code src} may be {@code dst}.
     *
     * @return false, with {@code dst} partly written, if a byte is not ASCII
     */
    public static boolean toUpperCaseAscii(byte[] src, int offset, byte[] dst) {
        return flipCaseAscii(src, offset, dst, 'a', 'z');
    }

    /** Like {@link #toUpperCaseAscii}, but to lower case. */
    public static boolean toLowerCaseAscii(byte[] src, int offset, byte[] dst) {
        return flipCaseAscii(src, offset, dst, 'A', 'Z');
    }

    /**
     * Copies the leading ASCII words of {@code src[offset, offset + dst.length)} to the end of
     * {@code dst} in reverse byte order.
     *
     * @return the number of bytes copied, a multiple of {@link Long#BYTES}
     */
    public static int reverseAsciiPrefix(byte[] src, int offset, byte[] dst) {
        int i = 0;
        for (; dst.length - i >= Long.BYTES; i += Long.BYTES) {
            final long word = readWord(src, offset + i);
            if ((word & HIGH_BITS) != 0) {
                break;
            }
            // read and written in the same byte order, so reversing the word reverses the bytes
            LONG_VIEW.set(dst, dst.length - i - Long.BYTES, Long.reverseBytes(word));
        }
        return i;
    }

    // Flips the case bit (0x20) of the bytes in [first, last].
    private static boolean flipCaseAscii(
            byte[] src, int offset, byte[] dst, char first, char last) {
        int i = 0;
        for (; dst.length - i >= Long.BYTES; i += Long.BYTES) {
            final long word = readWord(src, offset + i);
            if ((word & HIGH_BITS) != 0) {
                return false;
            }
            // high bit of each byte >= first and not > last (ASCII, so the sums never carry);
            // shifted down by 2 it is 0x20, the case bit
            final long inRange =
                    (word + ONES * (0x80 - first)) & ~(word + ONES * (0x80 - last - 1));
            LONG_VIEW.set(dst, i, word ^ ((inRange & HIGH_BITS) >>> 2));
        }
        for (; i < dst.length; i++) {
            final byte b = src[offset + i];
            if (b < 0) {
                return false;
            }
            dst[i] = b >= first && b <= last ? (byte) (b ^ 0x20) : b;
        }
        return true;
    }

    private static long readWord(byte[] bytes, int index) {
        return (long) LONG_VIEW.get(bytes, index);
    }

    // Non-zero if the word contains b: XOR turns a matching byte into zero, then finds a zero byte.
    private static long hasByte(long word, byte b) {
        final long x = word ^ (ONES * (b & 0xFF));
        return (x - ONES) & ~x & HIGH_BITS;
    }

    // Non-zero if the word contains a byte below n; "& ~word" ignores bytes of 0x80 and above.
    private static long hasByteLessThan(long word, int n) {
        return (word - ONES * n) & ~word & HIGH_BITS;
    }
}
