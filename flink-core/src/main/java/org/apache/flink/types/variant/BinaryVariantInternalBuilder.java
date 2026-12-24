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

package org.apache.flink.types.variant;

import org.apache.flink.annotation.Internal;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonFactoryBuilder;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParseException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.exc.InputCoercionException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.UUID;

import static org.apache.flink.types.variant.BinaryVariantUtil.ARRAY;
import static org.apache.flink.types.variant.BinaryVariantUtil.BASIC_TYPE_MASK;
import static org.apache.flink.types.variant.BinaryVariantUtil.BINARY;
import static org.apache.flink.types.variant.BinaryVariantUtil.DATE;
import static org.apache.flink.types.variant.BinaryVariantUtil.DECIMAL16;
import static org.apache.flink.types.variant.BinaryVariantUtil.DECIMAL4;
import static org.apache.flink.types.variant.BinaryVariantUtil.DECIMAL8;
import static org.apache.flink.types.variant.BinaryVariantUtil.DOUBLE;
import static org.apache.flink.types.variant.BinaryVariantUtil.FALSE;
import static org.apache.flink.types.variant.BinaryVariantUtil.FLOAT;
import static org.apache.flink.types.variant.BinaryVariantUtil.INT1;
import static org.apache.flink.types.variant.BinaryVariantUtil.INT2;
import static org.apache.flink.types.variant.BinaryVariantUtil.INT4;
import static org.apache.flink.types.variant.BinaryVariantUtil.INT8;
import static org.apache.flink.types.variant.BinaryVariantUtil.LONG_STR;
import static org.apache.flink.types.variant.BinaryVariantUtil.MAX_DECIMAL16_PRECISION;
import static org.apache.flink.types.variant.BinaryVariantUtil.MAX_DECIMAL4_PRECISION;
import static org.apache.flink.types.variant.BinaryVariantUtil.MAX_DECIMAL8_PRECISION;
import static org.apache.flink.types.variant.BinaryVariantUtil.MAX_SHORT_STR_SIZE;
import static org.apache.flink.types.variant.BinaryVariantUtil.NULL;
import static org.apache.flink.types.variant.BinaryVariantUtil.OBJECT;
import static org.apache.flink.types.variant.BinaryVariantUtil.SIZE_LIMIT;
import static org.apache.flink.types.variant.BinaryVariantUtil.TIME;
import static org.apache.flink.types.variant.BinaryVariantUtil.TIMESTAMP;
import static org.apache.flink.types.variant.BinaryVariantUtil.TIMESTAMP_LTZ;
import static org.apache.flink.types.variant.BinaryVariantUtil.TIMESTAMP_LTZ_NS;
import static org.apache.flink.types.variant.BinaryVariantUtil.TIMESTAMP_NS;
import static org.apache.flink.types.variant.BinaryVariantUtil.TRUE;
import static org.apache.flink.types.variant.BinaryVariantUtil.U16_MAX;
import static org.apache.flink.types.variant.BinaryVariantUtil.U24_MAX;
import static org.apache.flink.types.variant.BinaryVariantUtil.U24_SIZE;
import static org.apache.flink.types.variant.BinaryVariantUtil.U32_SIZE;
import static org.apache.flink.types.variant.BinaryVariantUtil.U8_MAX;
import static org.apache.flink.types.variant.BinaryVariantUtil.VERSION;
import static org.apache.flink.types.variant.BinaryVariantUtil.arrayHeader;
import static org.apache.flink.types.variant.BinaryVariantUtil.checkIndex;
import static org.apache.flink.types.variant.BinaryVariantUtil.encodeKey;
import static org.apache.flink.types.variant.BinaryVariantUtil.fitsVariantDecimal;
import static org.apache.flink.types.variant.BinaryVariantUtil.getMetadataKey;
import static org.apache.flink.types.variant.BinaryVariantUtil.handleArray;
import static org.apache.flink.types.variant.BinaryVariantUtil.handleObject;
import static org.apache.flink.types.variant.BinaryVariantUtil.objectHeader;
import static org.apache.flink.types.variant.BinaryVariantUtil.primitiveHeader;
import static org.apache.flink.types.variant.BinaryVariantUtil.readUnsigned;
import static org.apache.flink.types.variant.BinaryVariantUtil.shortStrHeader;
import static org.apache.flink.types.variant.BinaryVariantUtil.valueSize;
import static org.apache.flink.types.variant.BinaryVariantUtil.writeLong;

/* This file is based on source code from the Spark Project (http://spark.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** The internal builder for {@link BinaryVariant}. */
@Internal
public class BinaryVariantInternalBuilder {

    public static final VariantTypeException VARIANT_SIZE_LIMIT_EXCEPTION =
            new VariantTypeException("VARIANT_SIZE_LIMIT");
    public static final VariantTypeException VARIANT_DUPLICATE_KEY_EXCEPTION =
            new VariantTypeException("VARIANT_DUPLICATE_KEY");
    // Byte input is always UTF-8. Charset detection would take NUL bytes or a BOM as a UTF-16 or
    // UTF-32 hint and could turn input that is not valid JSON into a value.
    private static final JsonFactory JSON_FACTORY =
            new JsonFactoryBuilder().disable(JsonFactory.Feature.CHARSET_DETECTION).build();
    // An unscaled value fits DECIMAL4 or DECIMAL8 when its magnitude is below 10^precision.
    private static final long DECIMAL4_UNSCALED_LIMIT =
            BigInteger.TEN.pow(MAX_DECIMAL4_PRECISION).longValueExact();
    private static final long DECIMAL8_UNSCALED_LIMIT =
            BigInteger.TEN.pow(MAX_DECIMAL8_PRECISION).longValueExact();

    public BinaryVariantInternalBuilder(boolean allowDuplicateKeys) {
        this.allowDuplicateKeys = allowDuplicateKeys;
    }

    /**
     * Parse a JSON string as a Variant value.
     *
     * @throws IOException if any JSON parsing error happens.
     */
    public static BinaryVariant parseJson(String json, boolean allowDuplicateKeys)
            throws IOException {
        try (JsonParser parser = JSON_FACTORY.createParser(json)) {
            parser.nextToken();
            return parseJson(parser, allowDuplicateKeys);
        }
    }

    /**
     * Parse UTF-8 encoded JSON bytes as a Variant value. Invalid UTF-8 is rejected rather than
     * replaced with U+FFFD.
     *
     * @throws IOException if any JSON parsing error happens.
     */
    public static BinaryVariant parseJson(byte[] bytes, boolean allowDuplicateKeys)
            throws IOException {
        try (JsonParser parser = JSON_FACTORY.createParser(bytes)) {
            parser.nextToken();
            return parseJson(parser, allowDuplicateKeys);
        }
    }

    /** A parser of UTF-8 encoded JSON bytes, as {@link #parseJson(byte[], boolean)} uses. */
    public static JsonParser createParser(byte[] bytes) throws IOException {
        return JSON_FACTORY.createParser(bytes);
    }

    /**
     * Parse a JSON tree as a Variant value. Gives the same result as {@link #parseJson(String,
     * boolean)} on {@code node.toString()}, without printing the tree to text and parsing it again.
     *
     * @throws IOException if the tree holds a number out of the range of a double.
     */
    public static BinaryVariant parseJson(JsonNode node, boolean allowDuplicateKeys)
            throws IOException {
        try (JsonParser parser = node.traverse()) {
            parser.nextToken();
            return parseJson(parser, allowDuplicateKeys);
        }
    }

    /**
     * Similar {@link #parseJson(String, boolean)}, but takes a JSON parser instead of string input.
     */
    private static BinaryVariant parseJson(JsonParser parser, boolean allowDuplicateKeys)
            throws IOException {
        BinaryVariantInternalBuilder builder = new BinaryVariantInternalBuilder(allowDuplicateKeys);
        builder.buildJson(parser);
        return builder.build();
    }

    /** Appends the value at the current token, and leaves the parser at its last token. */
    public void appendJson(JsonParser parser) throws IOException {
        buildJson(parser);
    }

    // Build the variant metadata from `dictionaryKeys` and return the variant result.
    public BinaryVariant build() {
        int numKeys = dictionaryKeys.size();
        // Use long to avoid overflow in accumulating lengths.
        long dictionaryStringSize = 0;
        for (byte[] key : dictionaryKeys) {
            dictionaryStringSize += key.length;
        }
        // Determine the number of bytes required per offset entry.
        // The largest offset is the one-past-the-end value, which is total string size. It's very
        // unlikely that the number of keys could be larger, but incorporate that into the
        // calculation
        // in case of pathological data.
        long maxSize = Math.max(dictionaryStringSize, numKeys);
        if (maxSize > SIZE_LIMIT) {
            throw VARIANT_SIZE_LIMIT_EXCEPTION;
        }
        int offsetSize = getIntegerSize((int) maxSize);

        int offsetStart = 1 + offsetSize;
        int stringStart = offsetStart + (numKeys + 1) * offsetSize;
        long metadataSize = stringStart + dictionaryStringSize;

        if (metadataSize > SIZE_LIMIT) {
            throw VARIANT_SIZE_LIMIT_EXCEPTION;
        }
        byte[] metadata = new byte[(int) metadataSize];
        int headerByte = VERSION | ((offsetSize - 1) << 6);
        writeLong(metadata, 0, headerByte, 1);
        writeLong(metadata, 1, numKeys, offsetSize);
        int currentOffset = 0;
        for (int i = 0; i < numKeys; ++i) {
            writeLong(metadata, offsetStart + i * offsetSize, currentOffset, offsetSize);
            byte[] key = dictionaryKeys.get(i);
            System.arraycopy(key, 0, metadata, stringStart + currentOffset, key.length);
            currentOffset += key.length;
        }
        writeLong(metadata, offsetStart + numKeys * offsetSize, currentOffset, offsetSize);
        return new BinaryVariant(Arrays.copyOfRange(writeBuffer, 0, writePos), metadata);
    }

    public void appendString(String str) {
        appendString(str.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Appends a string given as UTF-8 bytes. The bytes are copied as they are, so the caller must
     * make sure they are valid UTF-8, which the variant spec requires of every string.
     */
    public void appendString(byte[] utf8) {
        appendString(utf8, 0, utf8.length);
    }

    /**
     * Like {@link #appendString(byte[])}, for the UTF-8 bytes {@code utf8[offset, offset +
     * length)}.
     */
    public void appendString(byte[] utf8, int offset, int length) {
        boolean longStr = length > MAX_SHORT_STR_SIZE;
        checkCapacity(1 + (longStr ? U32_SIZE : 0) + length);
        if (longStr) {
            writeBuffer[writePos++] = primitiveHeader(LONG_STR);
            writeLong(writeBuffer, writePos, length, U32_SIZE);
            writePos += U32_SIZE;
        } else {
            writeBuffer[writePos++] = shortStrHeader(length);
        }
        System.arraycopy(utf8, offset, writeBuffer, writePos, length);
        writePos += length;
    }

    public void appendNull() {
        checkCapacity(1);
        writeBuffer[writePos++] = primitiveHeader(NULL);
    }

    public void appendBoolean(boolean b) {
        checkCapacity(1);
        writeBuffer[writePos++] = primitiveHeader(b ? TRUE : FALSE);
    }

    public void appendByte(byte b) {
        checkCapacity(1 + 1);
        writeBuffer[writePos++] = primitiveHeader(INT1);
        writeLong(writeBuffer, writePos, b, 1);
        writePos += 1;
    }

    public void appendShort(short s) {
        checkCapacity(1 + 2);
        writeBuffer[writePos++] = primitiveHeader(INT2);
        writeLong(writeBuffer, writePos, s, 2);
        writePos += 2;
    }

    public void appendInt(int i) {
        checkCapacity(1 + 4);
        writeBuffer[writePos++] = primitiveHeader(INT4);
        writeLong(writeBuffer, writePos, i, 4);
        writePos += 4;
    }

    public void appendLong(long l) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(INT8);
        writeLong(writeBuffer, writePos, l, 8);
        writePos += 8;
    }

    public void appendNumeric(long l) {
        if (l == (byte) l) {
            appendByte((byte) l);
        } else if (l == (short) l) {
            appendShort((short) l);
        } else if (l == (int) l) {
            appendInt((int) l);
        } else {
            appendLong(l);
        }
    }

    public void appendDouble(double d) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(DOUBLE);
        writeLong(writeBuffer, writePos, Double.doubleToLongBits(d), 8);
        writePos += 8;
    }

    /**
     * Appends a decimal value to the variant builder. A negative scale is rescaled to 0, which
     * keeps the numeric value.
     *
     * @throws VariantTypeException if the precision or the scale of the rescaled decimal exceeds
     *     {@link BinaryVariantUtil#MAX_DECIMAL16_PRECISION}
     */
    public void appendDecimal(BigDecimal decimal) {
        final BigDecimal d = toVariantDecimal(decimal);
        checkCapacity(2 + 16);
        BigInteger unscaled = d.unscaledValue();
        if (fitsVariantDecimal(d, MAX_DECIMAL4_PRECISION)) {
            writeBuffer[writePos++] = primitiveHeader(DECIMAL4);
            writeBuffer[writePos++] = (byte) d.scale();
            writeLong(writeBuffer, writePos, unscaled.intValueExact(), 4);
            writePos += 4;
        } else if (fitsVariantDecimal(d, MAX_DECIMAL8_PRECISION)) {
            writeBuffer[writePos++] = primitiveHeader(DECIMAL8);
            writeBuffer[writePos++] = (byte) d.scale();
            writeLong(writeBuffer, writePos, unscaled.longValueExact(), 8);
            writePos += 8;
        } else {
            writeBuffer[writePos++] = primitiveHeader(DECIMAL16);
            writeBuffer[writePos++] = (byte) d.scale();
            // `toByteArray` returns a big-endian representation. We need to copy it reversely and
            // sign
            // extend it to 16 bytes.
            byte[] bytes = unscaled.toByteArray();
            for (int i = 0; i < bytes.length; ++i) {
                writeBuffer[writePos + i] = bytes[bytes.length - 1 - i];
            }
            byte sign = (byte) (bytes[0] < 0 ? -1 : 0);
            for (int i = bytes.length; i < 16; ++i) {
                writeBuffer[writePos + i] = sign;
            }
            writePos += 16;
        }
    }

    /**
     * Appends a decimal given as its unscaled value and scale. The result is the same as {@link
     * #appendDecimal(BigDecimal)} for {@code BigDecimal.valueOf(unscaled, scale)}, but a decimal
     * that fits {@link BinaryVariantUtil#DECIMAL4} or {@link BinaryVariantUtil#DECIMAL8} is written
     * without building a {@link BigDecimal}.
     */
    public void appendDecimal(long unscaled, int scale) {
        if (scale < 0
                || scale > MAX_DECIMAL8_PRECISION
                || unscaled <= -DECIMAL8_UNSCALED_LIMIT
                || unscaled >= DECIMAL8_UNSCALED_LIMIT) {
            appendDecimal(BigDecimal.valueOf(unscaled, scale));
            return;
        }
        checkCapacity(2 + 8);
        if (scale <= MAX_DECIMAL4_PRECISION
                && unscaled > -DECIMAL4_UNSCALED_LIMIT
                && unscaled < DECIMAL4_UNSCALED_LIMIT) {
            writeBuffer[writePos++] = primitiveHeader(DECIMAL4);
            writeBuffer[writePos++] = (byte) scale;
            writeLong(writeBuffer, writePos, unscaled, 4);
            writePos += 4;
        } else {
            writeBuffer[writePos++] = primitiveHeader(DECIMAL8);
            writeBuffer[writePos++] = (byte) scale;
            writeLong(writeBuffer, writePos, unscaled, 8);
            writePos += 8;
        }
    }

    /**
     * Appends a JSON number literal the way {@link #parseJson(String, boolean)} stores it: as the
     * smallest integer that holds it, else as a decimal, else as a double. A caller that holds JSON
     * in another form, such as a tree built by its own Jackson, uses this so its numbers match
     * {@code PARSE_JSON}. The literal is read with the same parser and number handling as {@code
     * PARSE_JSON}, so surrounding whitespace is allowed.
     *
     * @throws IOException if {@code literal} is not exactly one JSON number, or is out of the range
     *     of a double. The builder must not be used after that.
     */
    void appendJsonNumber(String literal) throws IOException {
        try (JsonParser parser = JSON_FACTORY.createParser(literal)) {
            final JsonToken token = parser.nextToken();
            if (token != JsonToken.VALUE_NUMBER_INT && token != JsonToken.VALUE_NUMBER_FLOAT) {
                throw new JsonParseException(parser, "Expected a JSON number but got " + token);
            }
            buildJson(parser);
            if (parser.nextToken() != null) {
                throw new JsonParseException(parser, "Unexpected content after the JSON number");
            }
        }
    }

    // The variant spec requires a scale in [0, 38] and a precision of at most 38.
    public static BigDecimal toVariantDecimal(BigDecimal d) {
        BigDecimal result = d;
        if (d.scale() < 0) {
            // A non-zero value with a scale below -38 has more than 38 digits after rescaling.
            // Reject it upfront because setScale is slow for exponents like 1e9999999 and throws
            // an ArithmeticException for exponents like 1e999999999.
            if (d.signum() != 0 && d.scale() < -MAX_DECIMAL16_PRECISION) {
                throw decimalOutOfRange(d);
            }
            // Rescaling a non-zero value gives it precision - scale digits. For example, 12345e34
            // has precision 5 and scale -34, so it has 5 - (-34) = 39 digits after rescaling.
            result = d.setScale(0);
        }
        if (!fitsVariantDecimal(result, MAX_DECIMAL16_PRECISION)) {
            throw decimalOutOfRange(d);
        }
        return result;
    }

    private static VariantTypeException decimalOutOfRange(BigDecimal d) {
        return new VariantTypeException(
                String.format(
                        "Decimal with precision %d and scale %d is outside the range supported by "
                                + "variant decimals. After rescaling a negative scale to 0, the "
                                + "precision and scale must not exceed %d.",
                        d.precision(), d.scale(), MAX_DECIMAL16_PRECISION));
    }

    public void appendDate(int daysSinceEpoch) {
        checkCapacity(1 + 4);
        writeBuffer[writePos++] = primitiveHeader(DATE);
        writeLong(writeBuffer, writePos, daysSinceEpoch, 4);
        writePos += 4;
    }

    public void appendTimestampLtz(long microsSinceEpoch) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(TIMESTAMP_LTZ);
        writeLong(writeBuffer, writePos, microsSinceEpoch, 8);
        writePos += 8;
    }

    public void appendTimestamp(long microsSinceEpoch) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(TIMESTAMP);
        writeLong(writeBuffer, writePos, microsSinceEpoch, 8);
        writePos += 8;
    }

    public void appendTime(long microsSinceMidnight) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(TIME);
        writeLong(writeBuffer, writePos, microsSinceMidnight, 8);
        writePos += 8;
    }

    public void appendTimestampLtzNanos(long nanosSinceEpoch) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(TIMESTAMP_LTZ_NS);
        writeLong(writeBuffer, writePos, nanosSinceEpoch, 8);
        writePos += 8;
    }

    public void appendTimestampNanos(long nanosSinceEpoch) {
        checkCapacity(1 + 8);
        writeBuffer[writePos++] = primitiveHeader(TIMESTAMP_NS);
        writeLong(writeBuffer, writePos, nanosSinceEpoch, 8);
        writePos += 8;
    }

    public void appendFloat(float f) {
        checkCapacity(1 + 4);
        writeBuffer[writePos++] = primitiveHeader(FLOAT);
        writeLong(writeBuffer, writePos, Float.floatToIntBits(f), 4);
        writePos += 4;
    }

    public void appendBinary(byte[] binary) {
        checkCapacity(1 + U32_SIZE + binary.length);
        writeBuffer[writePos++] = primitiveHeader(BINARY);
        writeLong(writeBuffer, writePos, binary.length, U32_SIZE);
        writePos += U32_SIZE;
        System.arraycopy(binary, 0, writeBuffer, writePos, binary.length);
        writePos += binary.length;
    }

    public void appendUuid(UUID uuid) {
        checkCapacity(1 + 16);
        writeBuffer[writePos++] = primitiveHeader(BinaryVariantUtil.UUID);
        // The variant spec stores UUIDs as 16 big-endian bytes: the most significant 8 bytes
        // followed by the least significant 8 bytes. UUID is the only primitive that is not
        // little-endian, so we use the big-endian writer instead of writeLong.
        BinaryVariantUtil.writeLongBigEndian(writeBuffer, writePos, uuid.getMostSignificantBits());
        BinaryVariantUtil.writeLongBigEndian(
                writeBuffer, writePos + 8, uuid.getLeastSignificantBits());
        writePos += 16;
    }

    // Add a key to the variant dictionary. If the key already exists, the dictionary is not
    // modified.
    // In either case, return the id of the key.
    public int addKey(String key) {
        int id;
        if (dictionary.containsKey(key)) {
            id = dictionary.get(key);
        } else {
            id = dictionaryKeys.size();
            dictionary.put(key, id);
            dictionaryKeys.add(encodeKey(key));
        }
        return id;
    }

    // Return the current write position of the variant builder. It is used together with
    // `finishWritingObject` or `finishWritingArray`.
    public int getWritePos() {
        return writePos;
    }

    // Add a field to the object that starts at `start`. Call it right before writing the value,
    // since the field records the current write position as its offset.
    public void addField(ArrayList<FieldEntry> fields, int start, String key) {
        fields.add(new FieldEntry(addKey(key), writePos - start));
    }

    // Finish writing a variant object after all of its fields have already been written. The
    // process
    // is as follows:
    // 1. The caller calls `getWritePos` before writing any fields to obtain the `start` parameter.
    // 2. The caller appends all the object fields to the builder. In the meantime, it should
    // maintain
    // the `fields` parameter. Before appending each field, it should append an entry to `fields` to
    // record the offset of the field. The offset is computed as `getWritePos() - start`.
    // 3. The caller calls `finishWritingObject` to finish writing a variant object.
    //
    // This function is responsible to sort the fields by the unsigned UTF-8 bytes of their keys,
    // as the variant spec requires. Fields whose keys have the same bytes are duplicates:
    // - when `allowDuplicateKeys` is true, the field with the greatest offset value (the last
    // appended one) is kept.
    // - otherwise, throw an exception.
    public void finishWritingObject(int start, ArrayList<FieldEntry> fields) {
        int size = fields.size();
        fields.sort(keyOrder);
        int maxId = size == 0 ? 0 : fields.get(0).id;
        if (allowDuplicateKeys) {
            int distinctPos = 0;
            // Maintain a list of distinct keys in-place.
            for (int i = 1; i < size; ++i) {
                maxId = Math.max(maxId, fields.get(i).id);
                if (keyOrder.compare(fields.get(i - 1), fields.get(i)) == 0) {
                    // Found a duplicate key. Keep the field with a greater offset.
                    if (fields.get(distinctPos).offset < fields.get(i).offset) {
                        fields.set(
                                distinctPos,
                                fields.get(distinctPos).withNewOffset(fields.get(i).offset));
                    }
                } else {
                    // Found a distinct key. Add the field to the list.
                    ++distinctPos;
                    fields.set(distinctPos, fields.get(i));
                }
            }
            if (distinctPos + 1 < fields.size()) {
                size = distinctPos + 1;
                // Resize `fields` to `size`.
                fields.subList(size, fields.size()).clear();
                // Sort the fields by offsets so that we can move the value data of each field to
                // the new
                // offset without overwriting the fields after it.
                fields.sort(Comparator.comparingInt(f -> f.offset));
                int currentOffset = 0;
                for (int i = 0; i < size; ++i) {
                    int oldOffset = fields.get(i).offset;
                    int fieldSize = valueSize(writeBuffer, start + oldOffset);
                    System.arraycopy(
                            writeBuffer,
                            start + oldOffset,
                            writeBuffer,
                            start + currentOffset,
                            fieldSize);
                    fields.set(i, fields.get(i).withNewOffset(currentOffset));
                    currentOffset += fieldSize;
                }
                writePos = start + currentOffset;
                // Change back to the sort order by field keys to meet the variant spec.
                fields.sort(keyOrder);
            }
        } else {
            for (int i = 1; i < size; ++i) {
                maxId = Math.max(maxId, fields.get(i).id);
                if (keyOrder.compare(fields.get(i - 1), fields.get(i)) == 0) {
                    throw VARIANT_DUPLICATE_KEY_EXCEPTION;
                }
            }
        }
        int dataSize = writePos - start;
        boolean largeSize = size > U8_MAX;
        int sizeBytes = largeSize ? U32_SIZE : 1;
        int idSize = getIntegerSize(maxId);
        int offsetSize = getIntegerSize(dataSize);
        // The space for header byte, object size, id list, and offset list.
        int headerSize = 1 + sizeBytes + size * idSize + (size + 1) * offsetSize;
        checkCapacity(headerSize);
        // Shift the just-written field data to make room for the object header section.
        System.arraycopy(writeBuffer, start, writeBuffer, start + headerSize, dataSize);
        writePos += headerSize;
        writeBuffer[start] = objectHeader(largeSize, idSize, offsetSize);
        writeLong(writeBuffer, start + 1, size, sizeBytes);
        int idStart = start + 1 + sizeBytes;
        int offsetStart = idStart + size * idSize;
        for (int i = 0; i < size; ++i) {
            writeLong(writeBuffer, idStart + i * idSize, fields.get(i).id, idSize);
            writeLong(writeBuffer, offsetStart + i * offsetSize, fields.get(i).offset, offsetSize);
        }
        writeLong(writeBuffer, offsetStart + size * offsetSize, dataSize, offsetSize);
    }

    // Finish writing a variant array after all of its elements have already been written. The
    // process
    // is similar to that of `finishWritingObject`.
    public void finishWritingArray(int start, ArrayList<Integer> offsets) {
        int dataSize = writePos - start;
        int size = offsets.size();
        boolean largeSize = size > U8_MAX;
        int sizeBytes = largeSize ? U32_SIZE : 1;
        int offsetSize = getIntegerSize(dataSize);
        // The space for header byte, object size, and offset list.
        int headerSize = 1 + sizeBytes + (size + 1) * offsetSize;
        checkCapacity(headerSize);
        // Shift the just-written field data to make room for the header section.
        System.arraycopy(writeBuffer, start, writeBuffer, start + headerSize, dataSize);
        writePos += headerSize;
        writeBuffer[start] = arrayHeader(largeSize, offsetSize);
        writeLong(writeBuffer, start + 1, size, sizeBytes);
        int offsetStart = start + 1 + sizeBytes;
        for (int i = 0; i < size; ++i) {
            writeLong(writeBuffer, offsetStart + i * offsetSize, offsets.get(i), offsetSize);
        }
        writeLong(writeBuffer, offsetStart + size * offsetSize, dataSize, offsetSize);
    }

    // Append a variant value to the variant builder. We need to insert the keys in the input
    // variant
    // into the current variant dictionary and rebuild it with new field ids. For scalar values in
    // the
    // input variant, we can directly copy the binary slice.
    public void appendVariant(BinaryVariant v) {
        // A nested variant, such as a field or an element of another variant, starts at its own
        // position in the shared buffer. getValue() would copy it to position 0 instead.
        appendVariantImpl(v.rawValue(), v.getMetadata(), v.getPos());
    }

    // Uses an explicit stack rather than recursion, so deeply nested input cannot overflow.
    private void appendVariantImpl(byte[] value, byte[] metadata, int pos) {
        checkIndex(pos, value.length);
        int rootType = value[pos] & BASIC_TYPE_MASK;
        if (rootType != OBJECT && rootType != ARRAY) {
            // Scalars are the common case on per-record paths, so skip allocating the stack.
            shallowAppendVariantImpl(value, pos);
            return;
        }
        final Deque<AppendFrame> stack = new ArrayDeque<>();
        appendOrPush(value, pos, stack);
        while (!stack.isEmpty()) {
            final AppendFrame frame = stack.peek();
            if (frame.index == frame.size) {
                stack.pop();
                if (frame.fields != null) {
                    finishWritingObject(frame.start, frame.fields);
                } else {
                    finishWritingArray(frame.start, frame.offsets);
                }
                continue;
            }
            int i = frame.index++;
            int offset =
                    readUnsigned(value, frame.offsetStart + frame.offsetSize * i, frame.offsetSize);
            if (frame.fields != null) {
                int id = readUnsigned(value, frame.idStart + frame.idSize * i, frame.idSize);
                addField(frame.fields, frame.start, getMetadataKey(metadata, id));
            } else {
                frame.offsets.add(writePos - frame.start);
            }
            int elementPos = frame.dataStart + offset;
            checkIndex(elementPos, value.length);
            appendOrPush(value, elementPos, stack);
        }
    }

    // Copies a scalar right away; for an object or array, pushes a frame whose children are
    // copied by the loop above.
    private void appendOrPush(byte[] value, int pos, Deque<AppendFrame> stack) {
        switch (value[pos] & BASIC_TYPE_MASK) {
            case OBJECT:
                stack.push(
                        handleObject(
                                value,
                                pos,
                                (size, idSize, offsetSize, idStart, offsetStart, dataStart) ->
                                        new AppendFrame(
                                                size,
                                                idSize,
                                                idStart,
                                                offsetSize,
                                                offsetStart,
                                                dataStart,
                                                writePos,
                                                true)));
                break;
            case ARRAY:
                stack.push(
                        handleArray(
                                value,
                                pos,
                                (size, offsetSize, offsetStart, dataStart) ->
                                        new AppendFrame(
                                                size,
                                                0,
                                                0,
                                                offsetSize,
                                                offsetStart,
                                                dataStart,
                                                writePos,
                                                false)));
                break;
            default:
                shallowAppendVariantImpl(value, pos);
                break;
        }
    }

    private static final class AppendFrame {
        private final int size;
        private final int idSize;
        private final int idStart;
        private final int offsetSize;
        private final int offsetStart;
        private final int dataStart;
        private final int start;
        // Exactly one is non-null: fields for an object, offsets for an array.
        private final ArrayList<FieldEntry> fields;
        private final ArrayList<Integer> offsets;
        private int index;

        private AppendFrame(
                int size,
                int idSize,
                int idStart,
                int offsetSize,
                int offsetStart,
                int dataStart,
                int start,
                boolean isObject) {
            this.size = size;
            this.idSize = idSize;
            this.idStart = idStart;
            this.offsetSize = offsetSize;
            this.offsetStart = offsetStart;
            this.dataStart = dataStart;
            this.start = start;
            this.fields = isObject ? new ArrayList<>(size) : null;
            this.offsets = isObject ? null : new ArrayList<>(size);
        }
    }

    private void shallowAppendVariantImpl(byte[] value, int pos) {
        int size = valueSize(value, pos);
        checkIndex(pos + size - 1, value.length);
        checkCapacity(size);
        System.arraycopy(value, pos, writeBuffer, writePos, size);
        writePos += size;
    }

    private void checkCapacity(int additional) {
        int required = writePos + additional;
        if (required > writeBuffer.length) {
            // Allocate a new buffer with a capacity of the next power of 2 of `required`.
            int newCapacity = Integer.highestOneBit(required);
            newCapacity = newCapacity < required ? newCapacity * 2 : newCapacity;
            if (newCapacity > SIZE_LIMIT) {
                throw VARIANT_SIZE_LIMIT_EXCEPTION;
            }
            byte[] newValue = new byte[newCapacity];
            System.arraycopy(writeBuffer, 0, newValue, 0, writePos);
            writeBuffer = newValue;
        }
    }

    // Temporarily store the information of a field. We need to collect all fields in an JSON
    // object,
    // sort them by their keys, and build the variant object in sorted order.
    public static final class FieldEntry {
        final int id;
        final int offset;

        FieldEntry(int id, int offset) {
            this.id = id;
            this.offset = offset;
        }

        FieldEntry withNewOffset(int newOffset) {
            return new FieldEntry(id, newOffset);
        }
    }

    private void buildJson(JsonParser parser) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == null) {
            throw new JsonParseException(parser, "Unexpected null token");
        }
        switch (token) {
            case START_OBJECT:
                {
                    ArrayList<FieldEntry> fields = new ArrayList<>();
                    int start = writePos;
                    while (parser.nextToken() != JsonToken.END_OBJECT) {
                        String key = parser.currentName();
                        parser.nextToken();
                        addField(fields, start, key);
                        buildJson(parser);
                    }
                    finishWritingObject(start, fields);
                    break;
                }
            case START_ARRAY:
                {
                    ArrayList<Integer> offsets = new ArrayList<>();
                    int start = writePos;
                    while (parser.nextToken() != JsonToken.END_ARRAY) {
                        offsets.add(writePos - start);
                        buildJson(parser);
                    }
                    finishWritingArray(start, offsets);
                    break;
                }
            default:
                scalar(parser, token, true);
        }
    }

    /** Fails where building the scalar at the current token would, without building it. */
    public void checkJsonScalar(JsonParser parser) throws IOException {
        scalar(parser, parser.currentToken(), false);
    }

    // Appends the scalar at the token, or with build false, only fails where appending would.
    private void scalar(JsonParser parser, JsonToken token, boolean build) throws IOException {
        switch (token) {
            case VALUE_STRING:
                // getText() would join a long value's segments with a per-char StringBuilder;
                // decoding checks UTF-8 and the length
                final char[] chars = parser.getTextCharacters();
                if (build) {
                    appendString(new String(chars, parser.getTextOffset(), parser.getTextLength()));
                }
                break;
            case VALUE_NUMBER_INT:
            case VALUE_NUMBER_FLOAT:
                number(parser, token, build);
                break;
            case VALUE_TRUE:
            case VALUE_FALSE:
                if (build) {
                    appendBoolean(token == JsonToken.VALUE_TRUE);
                }
                break;
            case VALUE_NULL:
                if (build) {
                    appendNull();
                }
                break;
            default:
                throw new JsonParseException(parser, "Unexpected token " + token);
        }
    }

    private void number(JsonParser parser, JsonToken token, boolean build) throws IOException {
        if (token == JsonToken.VALUE_NUMBER_INT) {
            try {
                final long value = parser.getLongValue();
                if (build) {
                    appendNumeric(value);
                }
                return;
            } catch (InputCoercionException ignored) {
                // doesn't fit any integer type, so a decimal or floating point
            }
        }
        if (token == JsonToken.VALUE_NUMBER_FLOAT) {
            // A parser over a JsonNode tree reports a decimal node printed as an integer, such as
            // -11 for -11E+0, as a float. PARSE_JSON of that text stores an integer.
            final Long value = longOf(parser.getText());
            if (value != null) {
                if (build) {
                    appendNumeric(value);
                }
                return;
            }
        }
        final BigDecimal decimal = decimalOf(parser.getText());
        if (decimal != null) {
            if (build) {
                appendDecimal(decimal);
            }
            return;
        }
        final double value = finiteDouble(parser);
        if (build) {
            appendDouble(value);
        }
    }

    // Choose the smallest unsigned integer type that can store `value`. A size, offset or id above
    // `U24_MAX` only occurs in a variant over the size limit.
    private int getIntegerSize(int value) {
        assert value >= 0;
        if (value > U24_MAX) {
            throw VARIANT_SIZE_LIMIT_EXCEPTION;
        }
        if (value <= U8_MAX) {
            return 1;
        }
        if (value <= U16_MAX) {
            return 2;
        }
        return U24_SIZE;
    }

    private static double finiteDouble(JsonParser parser) throws IOException {
        final double d = parser.getDoubleValue();
        // Jackson coerces out-of-range numbers like 1e400 to +/-Infinity. Reject them instead
        // of storing a non-finite double that toJson() could not render as valid JSON.
        if (Double.isInfinite(d) || Double.isNaN(d)) {
            throw new JsonParseException(
                    parser,
                    String.format(
                            "Numeric value '%s' is out of the range of double precision and cannot be stored as a Variant.",
                            parser.getText()));
        }
        return d;
    }

    // The integer text, such as "-11", as a long, or null.
    @Nullable
    private static Long longOf(String input) {
        for (int i = 0; i < input.length(); ++i) {
            char ch = input.charAt(i);
            if (ch != '-' && !(ch >= '0' && ch <= '9')) {
                return null;
            }
        }
        try {
            return Long.parseLong(input);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    // The JSON number as a decimal, or null. The input must only use the decimal format (an integer
    // value with an optional '.' in it) and must not use scientific notation. It also must fit into
    // the precision limitation of decimal types.
    @Nullable
    private static BigDecimal decimalOf(String input) {
        for (int i = 0; i < input.length(); ++i) {
            char ch = input.charAt(i);
            if (ch != '-' && ch != '.' && !(ch >= '0' && ch <= '9')) {
                return null;
            }
        }
        BigDecimal d = new BigDecimal(input);
        return fitsVariantDecimal(d, MAX_DECIMAL16_PRECISION) ? d : null;
    }

    // The write buffer in building the variant value. Its first `writePos` bytes has been written.
    private byte[] writeBuffer = new byte[128];
    private int writePos = 0;
    // Map keys to a monotonically increasing id.
    private final HashMap<String, Integer> dictionary = new HashMap<>();
    // Store all keys in `dictionary` in the order of id.
    private final ArrayList<byte[]> dictionaryKeys = new ArrayList<>();
    // Order fields by the stored UTF-8 bytes of their keys. Keys that differ as Strings but are
    // stored as the same bytes, such as an unpaired surrogate and '?', compare as equal.
    private final Comparator<FieldEntry> keyOrder =
            (a, b) -> Arrays.compareUnsigned(dictionaryKeys.get(a.id), dictionaryKeys.get(b.id));
    private final boolean allowDuplicateKeys;
}
