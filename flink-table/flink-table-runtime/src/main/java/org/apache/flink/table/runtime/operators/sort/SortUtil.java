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

package org.apache.flink.table.runtime.operators.sort;

import org.apache.flink.api.common.typeutils.base.NormalizedKeyUtil;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinarySection;
import org.apache.flink.table.data.binary.BinaryStringData;

import java.util.Arrays;

/** Util for sort. */
public class SortUtil {

    public static void minNormalizedKey(MemorySegment target, int offset, int numBytes) {
        // write min value.
        for (int i = 0; i < numBytes; i++) {
            target.put(offset + i, (byte) 0);
        }
    }

    /** Max unsigned byte is -1. */
    public static void maxNormalizedKey(MemorySegment target, int offset, int numBytes) {
        // write max value.
        for (int i = 0; i < numBytes; i++) {
            target.put(offset + i, (byte) -1);
        }
    }

    public static void putShortNormalizedKey(
            short value, MemorySegment target, int offset, int numBytes) {
        NormalizedKeyUtil.putShortNormalizedKey(value, target, offset, numBytes);
    }

    public static void putByteNormalizedKey(
            byte value, MemorySegment target, int offset, int numBytes) {
        NormalizedKeyUtil.putByteNormalizedKey(value, target, offset, numBytes);
    }

    public static void putBooleanNormalizedKey(
            boolean value, MemorySegment target, int offset, int numBytes) {
        NormalizedKeyUtil.putBooleanNormalizedKey(value, target, offset, numBytes);
    }

    /** UTF-8 supports bytes comparison. */
    public static void putStringNormalizedKey(
            StringData value, MemorySegment target, int offset, int numBytes) {
        BinaryStringData binaryString = (BinaryStringData) value;
        final int limit = offset + numBytes;
        final int end = binaryString.getSizeInBytes();
        for (int i = 0; i < end && offset < limit; i++) {
            target.put(offset++, binaryString.byteAt(i));
        }

        for (int i = offset; i < limit; i++) {
            target.put(i, (byte) 0);
        }
    }

    /** Just support the compact precision decimal. */
    public static void putDecimalNormalizedKey(
            DecimalData record, MemorySegment target, int offset, int len) {
        assert record.isCompact();
        putLongNormalizedKey(record.toUnscaledLong(), target, offset, len);
    }

    public static void putIntNormalizedKey(
            int value, MemorySegment target, int offset, int numBytes) {
        NormalizedKeyUtil.putIntNormalizedKey(value, target, offset, numBytes);
    }

    public static void putLongNormalizedKey(
            long value, MemorySegment target, int offset, int numBytes) {
        NormalizedKeyUtil.putLongNormalizedKey(value, target, offset, numBytes);
    }

    /** See http://stereopsis.com/radix.html for more details. */
    public static void putFloatNormalizedKey(
            float value, MemorySegment target, int offset, int numBytes) {
        int iValue = Float.floatToIntBits(value);
        iValue ^= ((iValue >> (Integer.SIZE - 1)) | Integer.MIN_VALUE);
        NormalizedKeyUtil.putUnsignedIntegerNormalizedKey(iValue, target, offset, numBytes);
    }

    /** See http://stereopsis.com/radix.html for more details. */
    public static void putDoubleNormalizedKey(
            double value, MemorySegment target, int offset, int numBytes) {
        long lValue = Double.doubleToLongBits(value);
        lValue ^= ((lValue >> (Long.SIZE - 1)) | Long.MIN_VALUE);
        NormalizedKeyUtil.putUnsignedLongNormalizedKey(lValue, target, offset, numBytes);
    }

    public static void putBinaryNormalizedKey(
            byte[] value, MemorySegment target, int offset, int numBytes) {
        final int limit = offset + numBytes;
        final int end = value.length;
        for (int i = 0; i < end && offset < limit; i++) {
            target.put(offset++, value[i]);
        }

        for (int i = offset; i < limit; i++) {
            target.put(i, (byte) 0);
        }
    }

    /** Support the compact precision TimestampData. */
    public static void putTimestampNormalizedKey(
            TimestampData value, MemorySegment target, int offset, int numBytes) {
        assert value.getNanoOfMillisecond() == 0;
        putLongNormalizedKey(value.getMillisecond(), target, offset, numBytes);
    }

    public static int compareBinary(byte[] a, byte[] b) {
        return Arrays.compareUnsigned(a, b);
    }

    /**
     * Compares binary field {@code pos1} of {@code row1} with binary field {@code pos2} of {@code
     * row2}. Fields of binary rows are compared without copying them.
     */
    public static int compareBinary(RowData row1, int pos1, RowData row2, int pos2) {
        if (row1 instanceof BinarySection && row2 instanceof BinarySection) {
            // binary fields are stored like strings, and getString() is a view of the bytes
            return row1.getString(pos1).compareTo(row2.getString(pos2));
        }
        return compareBinary(row1.getBinary(pos1), row2.getBinary(pos2));
    }
}
