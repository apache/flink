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

import org.apache.commons.lang3.ArrayUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SwarUtils}. */
class SwarUtilsTest {

    // Longer than four words, one word and a tail, so every byte is checked by each loop.
    private static final int LENGTH = 43;

    @Test
    void testIsAsciiOnAsciiRange() {
        final byte[] bytes = filled((byte) 'x');
        assertThat(SwarUtils.isAscii(bytes, 0, LENGTH)).isTrue();
        assertThat(SwarUtils.isAscii(bytes, 0, 0)).isTrue();
        assertThat(SwarUtils.asciiPrefix(bytes, 0, LENGTH)).isEqualTo(LENGTH);
    }

    @ParameterizedTest
    @MethodSource("indices")
    void testAsciiPrefix(int index) {
        final byte[] bytes = filled((byte) 'x');
        bytes[index] = (byte) 0x80;
        assertThat(SwarUtils.asciiPrefix(bytes, 0, LENGTH)).isEqualTo(index);
        // an unaligned start counts from the start, up to the byte unless it's before the start
        assertThat(SwarUtils.asciiPrefix(bytes, 1, LENGTH - 1))
                .isEqualTo(index == 0 ? LENGTH - 1 : index - 1);
        assertThat(SwarUtils.asciiPrefix(bytes, index + 1, LENGTH - index - 1))
                .isEqualTo(LENGTH - index - 1);
    }

    // bytes next to the ones searched for, and bytes of 0x80 and above
    @ParameterizedTest
    @ValueSource(bytes = {'x', ' ', '!', '#', '[', ']', 0x7F, (byte) 0x80, (byte) 0xFF})
    void testContainsAnyOrLessThanWithoutMatch(byte b) {
        assertThat(contains(filled(b), 0, LENGTH)).isFalse();
    }

    @ParameterizedTest
    @MethodSource("escapesAtEveryIndex")
    void testContainsAnyOrLessThan(byte b, int index) {
        final byte[] bytes = filled((byte) 0xC3);
        bytes[index] = b;
        assertThat(contains(bytes, 0, LENGTH)).isTrue();
        // an unaligned start still finds the byte, unless it's before the start
        assertThat(contains(bytes, 1, LENGTH - 1)).isEqualTo(index > 0);
        assertThat(contains(bytes, index + 1, LENGTH - index - 1)).isFalse();
    }

    // bytes from the limit up, and bytes of 0x80 and above
    @ParameterizedTest
    @ValueSource(bytes = {0x20, 'x', 0x7F, (byte) 0x80, (byte) 0xFF})
    void testContainsLessThanWithoutMatch(byte b) {
        assertThat(SwarUtils.containsLessThan(filled(b), 0, LENGTH, 0x20)).isFalse();
    }

    @ParameterizedTest
    @MethodSource("controlCharsAtEveryIndex")
    void testContainsLessThan(byte b, int index) {
        final byte[] bytes = filled((byte) 0xC3);
        bytes[index] = b;
        assertThat(SwarUtils.containsLessThan(bytes, 0, LENGTH, 0x20)).isTrue();
        // an unaligned start still finds the byte, unless it's before the start
        assertThat(SwarUtils.containsLessThan(bytes, 1, LENGTH - 1, 0x20)).isEqualTo(index > 0);
        assertThat(SwarUtils.containsLessThan(bytes, index + 1, LENGTH - index - 1, 0x20))
                .isFalse();
    }

    // the other bytes differ from b in the lowest bit, as the byte after a match, which the word
    // check can flag too
    @ParameterizedTest
    @MethodSource("searchedBytesAtEveryIndex")
    void testIndexOf(byte b, int index) {
        final byte[] bytes = filled((byte) (b ^ 1));
        bytes[index] = b;
        bytes[LENGTH - 1] = b;
        assertThat(SwarUtils.indexOf(bytes, 0, LENGTH, b)).isEqualTo(index);
        assertThat(SwarUtils.indexOf(bytes, index + 1, LENGTH, b))
                .isEqualTo(index == LENGTH - 1 ? -1 : LENGTH - 1);
        assertThat(SwarUtils.indexOf(bytes, 0, index, b)).isEqualTo(-1);
        assertThat(SwarUtils.indexOf(bytes, 0, LENGTH, (byte) (b ^ 2))).isEqualTo(-1);
    }

    @Test
    void testFlipCaseAscii() {
        final int offset = 3;
        final byte[] src = new byte[offset + 131];
        for (int i = offset; i < src.length; i++) {
            src[i] = (byte) (i % 128);
        }
        final String ascii = new String(src, offset, 131, StandardCharsets.US_ASCII);
        final byte[] upper = new byte[131];
        final byte[] lower = new byte[131];

        assertThat(SwarUtils.toUpperCaseAscii(src, offset, upper)).isTrue();
        assertThat(new String(upper, StandardCharsets.US_ASCII))
                .isEqualTo(ascii.toUpperCase(Locale.ROOT));
        assertThat(SwarUtils.toLowerCaseAscii(src, offset, lower)).isTrue();
        assertThat(new String(lower, StandardCharsets.US_ASCII))
                .isEqualTo(ascii.toLowerCase(Locale.ROOT));
        // in place
        assertThat(SwarUtils.toUpperCaseAscii(lower, 0, lower)).isTrue();
        assertThat(lower).isEqualTo(upper);
    }

    @ParameterizedTest
    @MethodSource("indices")
    void testFlipCaseAsciiOnNonAscii(int index) {
        final byte[] bytes = filled((byte) 'x');
        bytes[index] = (byte) 0xC3;
        assertThat(SwarUtils.toUpperCaseAscii(bytes, 0, new byte[LENGTH])).isFalse();
    }

    // the non-ASCII byte is at asciiLength, just past the range when it is LENGTH
    @ParameterizedTest
    @MethodSource("indicesAndLength")
    void testReverseAsciiPrefix(int asciiLength) {
        final int offset = 3;
        final byte[] src = new byte[offset + LENGTH + 1];
        for (int i = 0; i < LENGTH; i++) {
            src[offset + i] = (byte) ('a' + i % 26);
        }
        src[offset + asciiLength] = (byte) 0xC3;
        final byte[] dst = new byte[LENGTH];
        // whole words only, up to the word with the non-ASCII byte
        final int copied = asciiLength - asciiLength % Long.BYTES;
        assertThat(SwarUtils.reverseAsciiPrefix(src, offset, dst)).isEqualTo(copied);
        final byte[] expected = Arrays.copyOfRange(src, offset, offset + copied);
        ArrayUtils.reverse(expected);
        assertThat(Arrays.copyOfRange(dst, LENGTH - copied, LENGTH)).isEqualTo(expected);
    }

    static IntStream indices() {
        return IntStream.range(0, LENGTH);
    }

    static IntStream indicesAndLength() {
        return IntStream.rangeClosed(0, LENGTH);
    }

    // bytes of 0x80 and above are negative as Java bytes
    static Stream<Arguments> searchedBytesAtEveryIndex() {
        return atEveryIndex(
                (byte) 0x00, (byte) 'x', (byte) 0x7F, (byte) 0x80, (byte) 0xA4, (byte) 0xFF);
    }

    static Stream<Arguments> escapesAtEveryIndex() {
        return atEveryIndex((byte) '"', (byte) '\\', (byte) 0x00, (byte) 0x1F);
    }

    static Stream<Arguments> controlCharsAtEveryIndex() {
        return atEveryIndex((byte) 0x00, (byte) '\n', (byte) 0x1F);
    }

    private static Stream<Arguments> atEveryIndex(Byte... bytes) {
        return Stream.of(bytes).flatMap(b -> indices().mapToObj(i -> Arguments.of(b, i)));
    }

    private static boolean contains(byte[] bytes, int offset, int len) {
        return SwarUtils.containsAnyOrLessThan(bytes, offset, len, (byte) '"', (byte) '\\', 0x20);
    }

    private static byte[] filled(byte b) {
        final byte[] bytes = new byte[LENGTH];
        Arrays.fill(bytes, b);
        return bytes;
    }
}
