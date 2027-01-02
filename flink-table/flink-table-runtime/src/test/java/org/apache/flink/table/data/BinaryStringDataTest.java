/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.	See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.	You may obtain a copy of the License at
 *
 *		http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.data;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.binary.StringUtf8Utils;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.runtime.operators.sort.SortUtil;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.flink.table.data.binary.BinaryStringData.blankString;
import static org.apache.flink.table.data.binary.BinaryStringData.fromBytes;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.EMPTY_STRING_ARRAY;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.concat;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.concatWs;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.isEmpty;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.reverse;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.splitByWholeSeparatorPreserveAllTokens;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.substringSQL;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toByte;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toDecimal;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toDouble;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toFloat;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toInt;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toLong;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.toShort;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.trim;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.trimLeft;
import static org.apache.flink.table.data.binary.BinaryStringDataUtil.trimRight;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Test of {@link BinaryStringData}.
 *
 * <p>Tests that depend on the backing memory layout are parameterized over {@link Mode} and must
 * build their strings through {@link #fromString(Mode, String)} to cover all layouts. Tests that
 * are layout-independent are plain {@link Test}s.
 */
class BinaryStringDataTest {

    /** The backing memory layout that {@link #fromString(Mode, String)} produces. */
    enum Mode {
        ONE_SEG,
        MULTI_SEGS,
        STRING,
        RANDOM
    }

    private static BinaryStringData fromString(Mode mode, String str) {
        BinaryStringData string = BinaryStringData.fromString(str);

        if (mode == Mode.RANDOM) {
            mode = new Mode[] {Mode.ONE_SEG, Mode.MULTI_SEGS, Mode.STRING}[new Random().nextInt(3)];
        }

        if (mode == Mode.STRING) {
            return string;
        }
        if (mode == Mode.ONE_SEG || string.getSizeInBytes() < 2) {
            string.ensureMaterialized();
            return string;
        } else {
            int numBytes = string.getSizeInBytes();
            int pad = new Random().nextInt(5);
            int numBytesWithPad = numBytes + pad;
            int segSize = numBytesWithPad / 2 + 1;
            byte[] bytes1 = new byte[segSize];
            byte[] bytes2 = new byte[segSize];
            if (segSize - pad > 0 && numBytes >= segSize - pad) {
                string.getSegments()[0].get(0, bytes1, pad, segSize - pad);
            }
            string.getSegments()[0].get(segSize - pad, bytes2, 0, numBytes - segSize + pad);
            return BinaryStringData.fromAddress(
                    new MemorySegment[] {
                        MemorySegmentFactory.wrap(bytes1), MemorySegmentFactory.wrap(bytes2)
                    },
                    pad,
                    numBytes);
        }
    }

    /** Cases for the string-to-decimal conversion, shared by the string and binary-row tests. */
    private static final class DecimalCase {
        private final String str;
        private final int precision;
        private final int scale;

        private DecimalCase(String str, int precision, int scale) {
            this.str = str;
            this.precision = precision;
            this.scale = scale;
        }
    }

    private static final List<DecimalCase> DECIMAL_CASES =
            List.of(
                    new DecimalCase("12.345", 5, 3),
                    new DecimalCase("-12.345", 5, 3),
                    new DecimalCase("+12345", 5, 0),
                    new DecimalCase("-12345", 5, 0),
                    new DecimalCase("12345.", 5, 0),
                    new DecimalCase("-12345.", 5, 0),
                    new DecimalCase(".12345", 5, 5),
                    new DecimalCase("-.12345", 5, 5),
                    new DecimalCase("+12.345E3", 5, 0),
                    new DecimalCase("-12.345e3", 5, 0),
                    new DecimalCase("12.345e-3", 6, 6),
                    new DecimalCase("-12.345E-3", 6, 6),
                    new DecimalCase("12345E3", 8, 0),
                    new DecimalCase("-12345e3", 8, 0),
                    new DecimalCase("12345e-3", 5, 3),
                    new DecimalCase("-12345E-3", 5, 3),
                    new DecimalCase("+.12345E3", 5, 2),
                    new DecimalCase("-.12345e3", 5, 2),
                    new DecimalCase(".12345e-3", 8, 8),
                    new DecimalCase("-.12345E-3", 8, 8),
                    new DecimalCase("1234512345.1234", 18, 8),
                    new DecimalCase("-1234512345.1234", 18, 8),
                    new DecimalCase("1234512345.1234", 12, 2),
                    new DecimalCase("-1234512345.1234", 12, 2),
                    new DecimalCase("1234512345.1299", 12, 2),
                    new DecimalCase("-1234512345.1299", 12, 2),
                    new DecimalCase("999999999999999999", 18, 0),
                    new DecimalCase("1234512345.1234512345", 20, 10),
                    new DecimalCase("-1234512345.1234512345", 20, 10),
                    new DecimalCase("1234512345.1234512345", 15, 5),
                    new DecimalCase("-1234512345.1234512345", 15, 5),
                    new DecimalCase("12345123451234512345E-10", 20, 10),
                    new DecimalCase("-12345123451234512345E-10", 20, 10),
                    new DecimalCase("12345123451234512345E-10", 15, 5),
                    new DecimalCase("-12345123451234512345E-10", 15, 5),
                    new DecimalCase("999999999999999999999", 21, 0),
                    new DecimalCase("-999999999999999999999", 21, 0),
                    new DecimalCase("0.00000000000000000000123456789123456789", 38, 38),
                    new DecimalCase("-0.00000000000000000000123456789123456789", 38, 38),
                    new DecimalCase("0.00000000000000000000123456789123456789", 29, 29),
                    new DecimalCase("-0.00000000000000000000123456789123456789", 29, 29),
                    new DecimalCase("123456789123E-27", 18, 18),
                    new DecimalCase("-123456789123E-27", 18, 18),
                    new DecimalCase("123456789999E-27", 18, 18),
                    new DecimalCase("-123456789999E-27", 18, 18),
                    new DecimalCase("123456789123456789E-36", 18, 18),
                    new DecimalCase("-123456789123456789E-36", 18, 18),
                    new DecimalCase("123456789999999999E-36", 18, 18),
                    new DecimalCase("-123456789999999999E-36", 18, 18));

    private static Stream<Arguments> decimalCases() {
        return Arrays.stream(Mode.values())
                .flatMap(
                        mode ->
                                DECIMAL_CASES.stream()
                                        .map(c -> arguments(mode, c.str, c.precision, c.scale)));
    }

    /** Pairs every {@link Mode} with each of the given input strings. */
    private static Stream<Arguments> withModes(String... inputs) {
        return Arrays.stream(Mode.values())
                .flatMap(mode -> Arrays.stream(inputs).map(input -> arguments(mode, input)));
    }

    private static BinaryStringData offHeap(String text) {
        return offHeap(text.getBytes(UTF_8));
    }

    private static BinaryStringData offHeap(byte[] bytes) {
        final MemorySegment segment =
                MemorySegmentFactory.allocateUnpooledOffHeapMemory(bytes.length);
        segment.put(0, bytes);
        return BinaryStringData.fromAddress(new MemorySegment[] {segment}, 0, bytes.length);
    }

    private static BinaryStringData bin(String str) {
        return fromBytes(str.getBytes(UTF_8));
    }

    // the UTF-8 bytes of text from offset, in a segment that has bytes before and after them
    private static BinaryStringData slice(String text, int offset, int numBytes) {
        return BinaryStringData.fromAddress(
                new MemorySegment[] {MemorySegmentFactory.wrap(text.getBytes(UTF_8))},
                offset,
                numBytes);
    }

    // text in two segments of its size, with its first cut bytes at the end of the first one, so
    // cut 0 puts it in the second segment only; the bytes around it are filler
    private static BinaryStringData inTwoSegments(String text, int cut, String filler) {
        return inTwoSegments(text.getBytes(UTF_8), cut, filler.getBytes(UTF_8));
    }

    private static BinaryStringData inTwoSegments(byte[] bytes, int cut, byte[] fillerBytes) {
        final int size = bytes.length;
        final byte[] all = new byte[2 * size];
        for (int i = 0; i < all.length; i++) {
            all[i] = fillerBytes[i % fillerBytes.length];
        }
        System.arraycopy(bytes, 0, all, size - cut, size);
        return BinaryStringData.fromAddress(
                new MemorySegment[] {
                    MemorySegmentFactory.wrap(Arrays.copyOfRange(all, 0, size)),
                    MemorySegmentFactory.wrap(Arrays.copyOfRange(all, size, 2 * size))
                },
                size - cut,
                size);
    }

    /** Decodes UTF-8 bytes through one of the {@link StringUtf8Utils#decodeUTF8} entry points. */
    @FunctionalInterface
    private interface Utf8Decoder {
        String decode(byte[] bytes);
    }

    private static void checkBasic(Mode mode, String str, int len) {
        BinaryStringData s1 = fromString(mode, str);
        BinaryStringData s2 = fromBytes(str.getBytes(StandardCharsets.UTF_8));
        assertThat(s1.numChars()).isEqualTo(len);
        assertThat(s2.numChars()).isEqualTo(len);

        assertThat(s1).hasToString(str);
        assertThat(s2).hasToString(str);
        assertThat(s2).isEqualTo(s1);

        assertThat(s2.hashCode()).isEqualTo(s1.hashCode());

        assertThat(s1.compareTo(s2)).isZero();

        assertThat(s1.contains(s2)).isTrue();
        assertThat(s2.contains(s1)).isTrue();
        assertThat(s1.startsWith(s1)).isTrue();
        assertThat(s1.endsWith(s1)).isTrue();
    }

    @Nested
    @DisplayName("Basics")
    class Basics {

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void basicTest(Mode mode) {
            checkBasic(mode, "", 0);
            checkBasic(mode, ",", 1);
            checkBasic(mode, "hello", 5);
            checkBasic(mode, "hello world", 11);
            checkBasic(mode, "Flink中文社区", 9);
            checkBasic(mode, "中 文 社 区", 7);

            checkBasic(mode, "¡", 1); // 2 bytes char
            checkBasic(mode, "ку", 2); // 2 * 2 bytes chars
            checkBasic(mode, "︽﹋％", 3); // 3 * 3 bytes chars
            checkBasic(mode, "🤙", 1); // 4 bytes char
        }

        @Test
        void numCharsOfLoneSurrogate() {
            // a lone surrogate is encoded as '?', so it is one character as a string and as bytes
            final String str = "a" + (char) 0xD800 + "b";
            assertThat(BinaryStringData.fromString(str).numChars()).isEqualTo(3);
            assertThat(fromBytes(str.getBytes(UTF_8)).numChars()).isEqualTo(3);
        }

        @Test
        void numCharsWithOffset() {
            // longer than a word, so the ASCII check reads words
            assertThat(slice("xxhello worldxx", 2, 11).numChars()).isEqualTo(11);
            // a 2-byte character after a word of ASCII
            assertThat(slice("xxhello world¡xx", 2, 13).numChars()).isEqualTo(12);
        }

        @Test
        void numCharsOfInvalidUtf8() {
            // a stray continuation byte counts as one character
            assertThat(fromBytes(new byte[] {'a', (byte) 0x80, 'b'}).numChars()).isEqualTo(3);
            // a truncated 3-byte sequence at the end counts as one character
            assertThat(fromBytes(new byte[] {'a', (byte) 0xE4, (byte) 0xB8}).numChars())
                    .isEqualTo(2);
        }

        @Test
        void numCharsOfInvalidUtf8AfterToString() {
            // truncated 4-byte sequence followed by 'x', and an encoded surrogate
            for (byte[] bytes :
                    new byte[][] {
                        {(byte) 0xF0, (byte) 0x9F, (byte) 0x98, 'x'},
                        {(byte) 0xED, (byte) 0xA0, (byte) 0x80}
                    }) {
                final BinaryStringData str = fromBytes(bytes);
                final int fromBytes = str.numChars();
                // decodes and caches the Java string, with U+FFFD for the malformed bytes
                str.toString();
                assertThat(str.numChars()).as(Arrays.toString(bytes)).isEqualTo(fromBytes);
            }
        }

        @Test
        void numCharsOffHeap() {
            // no heap array, so the ASCII check is skipped
            assertThat(offHeap("hello world").numChars()).isEqualTo(11);
            assertThat(offHeap("hello world¡").numChars()).isEqualTo(12);
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void emptyStringTest(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(fromString(mode, "")).isEqualTo(empty);
            assertThat(fromBytes(new byte[0])).isEqualTo(empty);
            assertThat(empty.numChars()).isZero();
            assertThat(empty.getSizeInBytes()).isZero();
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void testIsEmpty(Mode mode) {
            assertThat(isEmpty(fromString(mode, ""))).isTrue();
            assertThat(isEmpty(BinaryStringData.fromBytes(new byte[] {}))).isTrue();
            assertThat(isEmpty(fromString(mode, "hello"))).isFalse();
            assertThat(isEmpty(BinaryStringData.fromBytes("hello".getBytes()))).isFalse();
            assertThat(isEmpty(fromString(mode, "中文"))).isFalse();
            assertThat(isEmpty(BinaryStringData.fromBytes("中文".getBytes()))).isFalse();
            assertThat(isEmpty(new BinaryStringData())).isTrue();
        }

        @Test
        void testLazy() {
            String javaStr = "haha";
            BinaryStringData str = BinaryStringData.fromString(javaStr);
            str.ensureMaterialized();

            // check reference same.
            assertThat(str.toString()).isSameAs(javaStr);
        }
    }

    @Nested
    @DisplayName("Comparison")
    class Comparison {

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void compareTo(Mode mode) {
            assertThat(fromString(mode, "   ").compareTo(blankString(3))).isZero();
            assertThat(fromString(mode, "").compareTo(fromString(mode, "a"))).isLessThan(0);
            assertThat(fromString(mode, "abc").compareTo(fromString(mode, "ABC"))).isGreaterThan(0);
            assertThat(fromString(mode, "abc0").compareTo(fromString(mode, "abc")))
                    .isGreaterThan(0);
            assertThat(fromString(mode, "abcabcabc").compareTo(fromString(mode, "abcabcabc")))
                    .isZero();
            assertThat(fromString(mode, "aBcabcabc").compareTo(fromString(mode, "Abcabcabc")))
                    .isGreaterThan(0);
            assertThat(fromString(mode, "Abcabcabc").compareTo(fromString(mode, "abcabcabC")))
                    .isLessThan(0);
            assertThat(fromString(mode, "abcabcabc").compareTo(fromString(mode, "abcabcabC")))
                    .isGreaterThan(0);

            assertThat(fromString(mode, "abc").compareTo(fromString(mode, "世界"))).isLessThan(0);
            assertThat(fromString(mode, "你好").compareTo(fromString(mode, "世界"))).isGreaterThan(0);
            assertThat(fromString(mode, "你好123").compareTo(fromString(mode, "你好122")))
                    .isGreaterThan(0);

            MemorySegment segment1 = MemorySegmentFactory.allocateUnpooledSegment(1024);
            MemorySegment segment2 = MemorySegmentFactory.allocateUnpooledSegment(1024);
            SortUtil.putStringNormalizedKey(fromString(mode, "abcabcabc"), segment1, 0, 9);
            SortUtil.putStringNormalizedKey(fromString(mode, "abcabcabC"), segment2, 0, 9);
            assertThat(segment1.compare(segment2, 0, 0, 9)).isGreaterThan(0);
            SortUtil.putStringNormalizedKey(fromString(mode, "abcab"), segment1, 0, 9);
            assertThat(segment1.compare(segment2, 0, 0, 9)).isLessThan(0);
        }

        @Test
        void compareToOnBinaryOnly() {
            // exactly one word, equal
            assertThat(bin("abcdefgh").compareTo(bin("abcdefgh"))).isZero();
            // one word plus a tail, mismatch in the tail
            assertThat(bin("abcdefgh1").compareTo(bin("abcdefgh2"))).isLessThan(0);
            // mismatch in the second word
            assertThat(bin("abcdefghijklmnoY").compareTo(bin("abcdefghijklmnoX"))).isGreaterThan(0);
            // two equal words, the longer string is greater
            assertThat(bin("abcdefghijklmnop").compareTo(bin("abcdefghijklmnopq"))).isLessThan(0);
            // high bit in the first byte of a word: a signed compare would order these wrongly
            assertThat(bin("éabcdefg").compareTo(bin("aabcdefgh"))).isGreaterThan(0);
            assertThat(bin("abcdefgh世界ab").compareTo(bin("abcdefghabcdefgh"))).isGreaterThan(0);
            // non-zero offset
            assertThat(slice("xxabcdefghij", 2, 10).compareTo(bin("abcdefghik"))).isLessThan(0);
            assertThat(bin("abcdefghik").compareTo(slice("xxabcdefghij", 2, 10))).isGreaterThan(0);
        }

        @Test
        void testMultiSegments() {

            // prepare
            MemorySegment[] segments1 = new MemorySegment[2];
            segments1[0] = MemorySegmentFactory.wrap(new byte[10]);
            segments1[1] = MemorySegmentFactory.wrap(new byte[10]);
            segments1[0].put(5, "abcde".getBytes(UTF_8), 0, 5);
            segments1[1].put(0, "aaaaa".getBytes(UTF_8), 0, 5);

            MemorySegment[] segments2 = new MemorySegment[2];
            segments2[0] = MemorySegmentFactory.wrap(new byte[5]);
            segments2[1] = MemorySegmentFactory.wrap(new byte[5]);
            segments2[0].put(0, "abcde".getBytes(UTF_8), 0, 5);
            segments2[1].put(0, "b".getBytes(UTF_8), 0, 1);

            // test go ahead both
            BinaryStringData binaryString1 = BinaryStringData.fromAddress(segments1, 5, 10);
            BinaryStringData binaryString2 = BinaryStringData.fromAddress(segments2, 0, 6);
            assertThat(binaryString1).hasToString("abcdeaaaaa");
            assertThat(binaryString2).hasToString("abcdeb");
            assertThat(binaryString1.compareTo(binaryString2)).isEqualTo(-1);

            // test needCompare == len
            binaryString1 = BinaryStringData.fromAddress(segments1, 5, 5);
            binaryString2 = BinaryStringData.fromAddress(segments2, 0, 5);
            assertThat(binaryString1).hasToString("abcde");
            assertThat(binaryString2).hasToString("abcde");
            assertThat(binaryString1.compareTo(binaryString2)).isZero();

            // test find the first segment of this string
            binaryString1 = BinaryStringData.fromAddress(segments1, 10, 5);
            binaryString2 = BinaryStringData.fromAddress(segments2, 0, 5);
            assertThat(binaryString1).hasToString("aaaaa");
            assertThat(binaryString2).hasToString("abcde");
            assertThat(binaryString1.compareTo(binaryString2)).isEqualTo(-1);
            assertThat(binaryString2.compareTo(binaryString1)).isEqualTo(1);

            // test go ahead single
            segments2 = new MemorySegment[] {MemorySegmentFactory.wrap(new byte[10])};
            segments2[0].put(4, "abcdeb".getBytes(UTF_8), 0, 6);
            binaryString1 = BinaryStringData.fromAddress(segments1, 5, 10);
            binaryString2 = BinaryStringData.fromAddress(segments2, 4, 6);
            assertThat(binaryString1).hasToString("abcdeaaaaa");
            assertThat(binaryString2).hasToString("abcdeb");
            assertThat(binaryString1.compareTo(binaryString2)).isEqualTo(-1);
            assertThat(binaryString2.compareTo(binaryString1)).isEqualTo(1);
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void testEmptyString(Mode mode) {
            BinaryStringData str2 = fromString(mode, "hahahahah");
            BinaryStringData str3;
            MemorySegment[] segments = new MemorySegment[2];
            segments[0] = MemorySegmentFactory.wrap(new byte[10]);
            segments[1] = MemorySegmentFactory.wrap(new byte[10]);
            str3 = BinaryStringData.fromAddress(segments, 15, 0);

            assertThat(BinaryStringData.EMPTY_UTF8.compareTo(str2)).isLessThan(0);
            assertThat(str2.compareTo(BinaryStringData.EMPTY_UTF8)).isGreaterThan(0);

            assertThat(BinaryStringData.EMPTY_UTF8.compareTo(str3)).isZero();
            assertThat(str3.compareTo(BinaryStringData.EMPTY_UTF8)).isZero();

            assertThat(str2).isNotEqualTo(BinaryStringData.EMPTY_UTF8);
            assertThat(BinaryStringData.EMPTY_UTF8).isNotEqualTo(str2);

            assertThat(str3).isEqualTo(BinaryStringData.EMPTY_UTF8);
            assertThat(BinaryStringData.EMPTY_UTF8).isEqualTo(str3);
        }
    }

    @Nested
    @DisplayName("Search")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class Search {

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void contains(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(empty.contains(empty)).isTrue();
            assertThat(fromString(mode, "hello").contains(fromString(mode, "ello"))).isTrue();
            assertThat(fromString(mode, "hello").contains(fromString(mode, "vello"))).isFalse();
            assertThat(fromString(mode, "hello").contains(fromString(mode, "hellooo"))).isFalse();
            assertThat(fromString(mode, "大千世界").contains(fromString(mode, "千世界"))).isTrue();
            assertThat(fromString(mode, "大千世界").contains(fromString(mode, "世千"))).isFalse();
            assertThat(fromString(mode, "大千世界").contains(fromString(mode, "大千世界好"))).isFalse();
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void startsWith(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(empty.startsWith(empty)).isTrue();
            assertThat(fromString(mode, "hello").startsWith(fromString(mode, "hell"))).isTrue();
            assertThat(fromString(mode, "hello").startsWith(fromString(mode, "ell"))).isFalse();
            assertThat(fromString(mode, "hello").startsWith(fromString(mode, "hellooo"))).isFalse();
            assertThat(fromString(mode, "数据砖头").startsWith(fromString(mode, "数据"))).isTrue();
            assertThat(fromString(mode, "大千世界").startsWith(fromString(mode, "千"))).isFalse();
            assertThat(fromString(mode, "大千世界").startsWith(fromString(mode, "大千世界好"))).isFalse();
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void endsWith(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(empty.endsWith(empty)).isTrue();
            assertThat(fromString(mode, "hello").endsWith(fromString(mode, "ello"))).isTrue();
            assertThat(fromString(mode, "hello").endsWith(fromString(mode, "ellov"))).isFalse();
            assertThat(fromString(mode, "hello").endsWith(fromString(mode, "hhhello"))).isFalse();
            assertThat(fromString(mode, "大千世界").endsWith(fromString(mode, "世界"))).isTrue();
            assertThat(fromString(mode, "大千世界").endsWith(fromString(mode, "世"))).isFalse();
            assertThat(fromString(mode, "数据砖头").endsWith(fromString(mode, "我的数据砖头"))).isFalse();
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void indexOf(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(empty.indexOf(empty, 0)).isZero();
            assertThat(empty.indexOf(fromString(mode, "l"), 0)).isEqualTo(-1);
            assertThat(fromString(mode, "hello").indexOf(empty, 0)).isZero();
            assertThat(fromString(mode, "hello").indexOf(fromString(mode, "l"), 0)).isEqualTo(2);
            assertThat(fromString(mode, "hello").indexOf(fromString(mode, "l"), 3)).isEqualTo(3);
            assertThat(fromString(mode, "hello").indexOf(fromString(mode, "a"), 0)).isEqualTo(-1);
            assertThat(fromString(mode, "hello").indexOf(fromString(mode, "ll"), 0)).isEqualTo(2);
            assertThat(fromString(mode, "hello").indexOf(fromString(mode, "ll"), 4)).isEqualTo(-1);
            assertThat(fromString(mode, "数据砖头").indexOf(fromString(mode, "据砖"), 0)).isEqualTo(1);
            assertThat(fromString(mode, "数据砖头").indexOf(fromString(mode, "数"), 3)).isEqualTo(-1);
            assertThat(fromString(mode, "数据砖头").indexOf(fromString(mode, "数"), 0)).isZero();
            assertThat(fromString(mode, "数据砖头").indexOf(fromString(mode, "头"), 0)).isEqualTo(3);
        }

        // texts longer than a word, so that the search goes through whole words; the needle,
        // the text and the start of the search for each case
        Stream<Arguments> longSearches() {
            return Stream.of(
                    arguments("abc", "abababababababababababababc", 0),
                    arguments("abd", "abababababababababababababc", 0),
                    // a negative start is the start of the text
                    arguments("abc", "abababababababababababababc", -5),
                    arguments("y", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxy", 0),
                    arguments("world", "hello world, hello world", 7),
                    arguments("xyz", "数据砖头数据砖头数据砖头xyz", 0),
                    arguments("数据", "数据砖头数据砖头数据砖头", 5),
                    arguments("abc", "ab数据ab数据ab数据abc", 3),
                    // a match would end after the text
                    arguments("aab", "xxxxxxxxxxxxxxxa", 0),
                    arguments("aaaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaaa", 0),
                    // characters above U+FFFF are 4 bytes and one character
                    arguments("b", "😀a😀😀😀😀😀😀b", 0),
                    arguments("😀b", "a😀😀😀😀😀😀😀😀b", 3),
                    arguments("xyz", "abcdefghij😀klmnop😀xyz", 0));
        }

        // the needle before and after the text must not be found
        @ParameterizedTest(name = "{0} in {1} from {2}")
        @MethodSource("longSearches")
        void searchInSlicedText(String needle, String text, int from) {
            final int pad = needle.getBytes(UTF_8).length;
            final BinaryStringData sliced =
                    slice(needle + text + needle, pad, text.getBytes(UTF_8).length);
            checkSearch(sliced, BinaryStringData.fromString(needle), needle, text, from);
        }

        @ParameterizedTest(name = "{0} in {1} from {2}")
        @MethodSource("longSearches")
        void searchInOffHeapText(String needle, String text, int from) {
            checkSearch(offHeap(text), BinaryStringData.fromString(needle), needle, text, from);
        }

        // every split of the text, with copies of the needle around it that must not be found;
        // a cut of the text's length is the text in one segment
        @ParameterizedTest(name = "{0} in {1} from {2}")
        @MethodSource("longSearches")
        void searchInTextOverTwoSegments(String needle, String text, int from) {
            final BinaryStringData sub = BinaryStringData.fromString(needle);
            for (int cut = 0; cut <= text.getBytes(UTF_8).length; cut++) {
                checkSearch(
                        inTwoSegments(text, cut, needle), sub, needle, text, from, "cut " + cut);
            }
        }

        // every split of the needle, searched for in a text in one segment
        @ParameterizedTest(name = "{0} in {1} from {2}")
        @MethodSource("longSearches")
        void searchForNeedleOverTwoSegments(String needle, String text, int from) {
            final BinaryStringData str = BinaryStringData.fromString(text);
            for (int cut = 0; cut <= needle.getBytes(UTF_8).length; cut++) {
                checkSearch(str, inTwoSegments(needle, cut, "#"), needle, text, from, "cut " + cut);
            }
        }

        @Test
        void indexOfSkipsMatchInsideCharacter() {
            // 0xA4 is the second byte of '¤' (C2 A4); alone, it counts as one character
            final byte[] bytes = new byte[17];
            for (int i = 0; i < 16; i += 2) {
                bytes[i] = (byte) 0xC2;
                bytes[i + 1] = (byte) 0xA4;
            }
            bytes[16] = (byte) 0xA4;
            final BinaryStringData needle = fromBytes(new byte[] {(byte) 0xA4});
            checkSkipsMatchInsideCharacter(fromBytes(bytes), needle, "one segment");
            checkSkipsMatchInsideCharacter(offHeap(bytes), needle, "off-heap");
            for (int cut = 0; cut <= bytes.length; cut++) {
                checkSkipsMatchInsideCharacter(
                        inTwoSegments(bytes, cut, new byte[] {'#'}), needle, "cut " + cut);
            }
        }

        @Test
        void indexOfInEmptyOffHeapText() {
            // the off-heap segment has no bytes
            final BinaryStringData empty = offHeap("");
            assertThat(empty.indexOf(BinaryStringData.fromString("a"), 0)).isEqualTo(-1);
            assertThat(empty.indexOf(BinaryStringData.fromString(""), 0)).isZero();
        }

        private void checkSkipsMatchInsideCharacter(
                BinaryStringData str, BinaryStringData needle, String description) {
            assertThat(str.indexOf(needle, 0)).as(description).isEqualTo(8);
            assertThat(str.contains(needle)).as(description).isTrue();
        }

        private void checkSearch(
                BinaryStringData str, BinaryStringData sub, String needle, String text, int from) {
            checkSearch(str, sub, needle, text, from, "");
        }

        // the expected results come from String, with indices in code points, as
        // BinaryStringData counts characters
        private void checkSearch(
                BinaryStringData str,
                BinaryStringData sub,
                String needle,
                String text,
                int from,
                String description) {
            // indexOf starts at the start of the text for a negative from, and finds nothing after
            // its end
            final int start = Math.min(Math.max(from, 0), text.codePointCount(0, text.length()));
            final int index = text.indexOf(needle, text.offsetByCodePoints(0, start));
            assertThat(str.indexOf(sub, from))
                    .as(description)
                    .isEqualTo(index < 0 ? -1 : text.codePointCount(0, index));
            assertThat(str.contains(sub)).as(description).isEqualTo(text.contains(needle));
            assertThat(splitByWholeSeparatorPreserveAllTokens(str, sub))
                    .as(description)
                    .extracting(BinaryStringData::toString)
                    .containsExactly(text.split(Pattern.quote(needle), -1));
        }
    }

    @Nested
    @DisplayName("Manipulation")
    class Manipulation {

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void concatTest(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(concat()).isEqualTo(empty);
            assertThat(concat((BinaryStringData) null)).isNull();
            assertThat(concat(empty)).isEqualTo(empty);
            assertThat(concat(fromString(mode, "ab"))).isEqualTo(fromString(mode, "ab"));
            assertThat(concat(fromString(mode, "a"), fromString(mode, "b")))
                    .isEqualTo(fromString(mode, "ab"));
            assertThat(concat(fromString(mode, "a"), fromString(mode, "b"), fromString(mode, "c")))
                    .isEqualTo(fromString(mode, "abc"));
            assertThat(concat(fromString(mode, "a"), null, fromString(mode, "c"))).isNull();
            assertThat(concat(fromString(mode, "a"), null, null)).isNull();
            assertThat(concat(null, null, null)).isNull();
            assertThat(concat(fromString(mode, "数据"), fromString(mode, "砖头")))
                    .isEqualTo(fromString(mode, "数据砖头"));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void concatWsTest(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            // Returns empty if the separator is null
            assertThat(concatWs(null, (BinaryStringData) null)).isNull();
            assertThat(concatWs(null, fromString(mode, "a"))).isNull();

            // If separator is null, concatWs should skip all null inputs and never return null.
            BinaryStringData sep = fromString(mode, "哈哈");
            assertThat(concatWs(sep, empty)).isEqualTo(empty);
            assertThat(concatWs(sep, fromString(mode, "ab"))).isEqualTo(fromString(mode, "ab"));
            assertThat(concatWs(sep, fromString(mode, "a"), fromString(mode, "b")))
                    .isEqualTo(fromString(mode, "a哈哈b"));
            assertThat(
                            concatWs(
                                    sep,
                                    fromString(mode, "a"),
                                    fromString(mode, "b"),
                                    fromString(mode, "c")))
                    .isEqualTo(fromString(mode, "a哈哈b哈哈c"));
            assertThat(concatWs(sep, fromString(mode, "a"), null, fromString(mode, "c")))
                    .isEqualTo(fromString(mode, "a哈哈c"));
            assertThat(concatWs(sep, fromString(mode, "a"), null, null))
                    .isEqualTo(fromString(mode, "a"));
            assertThat(concatWs(sep, null, null, null)).isEqualTo(empty);
            assertThat(concatWs(sep, fromString(mode, "数据"), fromString(mode, "砖头")))
                    .isEqualTo(fromString(mode, "数据哈哈砖头"));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void substring(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(fromString(mode, "hello").substring(0, 0)).isEqualTo(empty);
            assertThat(fromString(mode, "hello").substring(1, 3)).isEqualTo(fromString(mode, "el"));
            assertThat(fromString(mode, "数据砖头").substring(0, 1)).isEqualTo(fromString(mode, "数"));
            assertThat(fromString(mode, "数据砖头").substring(1, 3)).isEqualTo(fromString(mode, "据砖"));
            assertThat(fromString(mode, "数据砖头").substring(3, 5)).isEqualTo(fromString(mode, "头"));
            assertThat(fromString(mode, "ߵ梷").substring(0, 2)).isEqualTo(fromString(mode, "ߵ梷"));
            // the ASCII prefix ends inside, after or before the substring
            assertThat(fromString(mode, "ab数据").substring(1, 3)).isEqualTo(fromString(mode, "b数"));
            assertThat(fromString(mode, "ab数据").substring(0, 2)).isEqualTo(fromString(mode, "ab"));
            assertThat(fromString(mode, "ab数据").substring(3, 4)).isEqualTo(fromString(mode, "据"));
            // the ASCII prefix is found with 8 and 32 byte words
            assertThat(fromString(mode, "abcdefghij数据").substring(9, 11))
                    .isEqualTo(fromString(mode, "j数"));
            assertThat(fromString(mode, "abcdefghijklmnopqrstuvwxyz0123456789").substring(30, 33))
                    .isEqualTo(fromString(mode, "456"));
            // a negative begin index starts at the first char
            assertThat(fromString(mode, "hello").substring(-2, 2))
                    .isEqualTo(fromString(mode, "he"));
        }

        @Test
        void substringOffHeap() {
            // no heap array, so the ASCII prefix is not skipped
            assertThat(offHeap("hello").substring(1, 3))
                    .isEqualTo(BinaryStringData.fromString("el"));
            assertThat(offHeap("ab数据").substring(1, 3))
                    .isEqualTo(BinaryStringData.fromString("b数"));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void trims(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(fromString(mode, "1").trim()).isEqualTo(fromString(mode, "1"));

            assertThat(fromString(mode, "  hello ").trim()).isEqualTo(fromString(mode, "hello"));
            assertThat(trimLeft(fromString(mode, "  hello ")))
                    .isEqualTo(fromString(mode, "hello "));
            assertThat(trimRight(fromString(mode, "  hello ")))
                    .isEqualTo(fromString(mode, "  hello"));

            assertThat(trim(fromString(mode, "  hello "), false, false, fromString(mode, " ")))
                    .isEqualTo(fromString(mode, "  hello "));
            assertThat(trim(fromString(mode, "  hello "), true, true, fromString(mode, " ")))
                    .isEqualTo(fromString(mode, "hello"));
            assertThat(trim(fromString(mode, "  hello "), true, false, fromString(mode, " ")))
                    .isEqualTo(fromString(mode, "hello "));
            assertThat(trim(fromString(mode, "  hello "), false, true, fromString(mode, " ")))
                    .isEqualTo(fromString(mode, "  hello"));
            assertThat(trim(fromString(mode, "xxxhellox"), true, true, fromString(mode, "x")))
                    .isEqualTo(fromString(mode, "hello"));

            assertThat(trim(fromString(mode, "xxxhellox"), fromString(mode, "xoh")))
                    .isEqualTo(fromString(mode, "ell"));

            assertThat(trimLeft(fromString(mode, "xxxhellox"), fromString(mode, "xoh")))
                    .isEqualTo(fromString(mode, "ellox"));

            assertThat(trimRight(fromString(mode, "xxxhellox"), fromString(mode, "xoh")))
                    .isEqualTo(fromString(mode, "xxxhell"));

            assertThat(empty.trim()).isEqualTo(empty);
            assertThat(fromString(mode, "  ").trim()).isEqualTo(empty);
            assertThat(trimLeft(fromString(mode, "  "))).isEqualTo(empty);
            assertThat(trimRight(fromString(mode, "  "))).isEqualTo(empty);

            assertThat(fromString(mode, "  数据砖头 ").trim()).isEqualTo(fromString(mode, "数据砖头"));
            assertThat(trimLeft(fromString(mode, "  数据砖头 "))).isEqualTo(fromString(mode, "数据砖头 "));
            assertThat(trimRight(fromString(mode, "  数据砖头 ")))
                    .isEqualTo(fromString(mode, "  数据砖头"));

            assertThat(fromString(mode, "数据砖头").trim()).isEqualTo(fromString(mode, "数据砖头"));
            assertThat(trimLeft(fromString(mode, "数据砖头"))).isEqualTo(fromString(mode, "数据砖头"));
            assertThat(trimRight(fromString(mode, "数据砖头"))).isEqualTo(fromString(mode, "数据砖头"));

            assertThat(trim(fromString(mode, "年年岁岁, 岁岁年年"), fromString(mode, "年岁 ")))
                    .isEqualTo(fromString(mode, ","));
            assertThat(trimLeft(fromString(mode, "年年岁岁, 岁岁年年"), fromString(mode, "年岁 ")))
                    .isEqualTo(fromString(mode, ", 岁岁年年"));
            assertThat(trimRight(fromString(mode, "年年岁岁, 岁岁年年"), fromString(mode, "年岁 ")))
                    .isEqualTo(fromString(mode, "年年岁岁,"));

            char[] charsLessThan0x20 = new char[10];
            Arrays.fill(charsLessThan0x20, (char) (' ' - 1));
            String stringStartingWithSpace =
                    new String(charsLessThan0x20) + "hello" + new String(charsLessThan0x20);
            assertThat(fromString(mode, stringStartingWithSpace).trim())
                    .isEqualTo(fromString(mode, stringStartingWithSpace));
            assertThat(trimLeft(fromString(mode, stringStartingWithSpace)))
                    .isEqualTo(fromString(mode, stringStartingWithSpace));
            assertThat(trimRight(fromString(mode, stringStartingWithSpace)))
                    .isEqualTo(fromString(mode, stringStartingWithSpace));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void testSqlSubstring(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(substringSQL(fromString(mode, "hello"), 2))
                    .isEqualTo(fromString(mode, "ello"));
            assertThat(substringSQL(fromString(mode, "hello"), 2, 3))
                    .isEqualTo(fromString(mode, "ell"));
            assertThat(substringSQL(empty, 2, 3)).isEqualTo(empty);
            assertThat(substringSQL(fromString(mode, "hello"), 0, -1)).isNull();
            assertThat(substringSQL(fromString(mode, "hello"), 10)).isEqualTo(empty);
            assertThat(substringSQL(fromString(mode, "hello"), 0, 3))
                    .isEqualTo(fromString(mode, "hel"));
            assertThat(substringSQL(fromString(mode, "hello"), -2, 3))
                    .isEqualTo(fromString(mode, "lo"));
            assertThat(substringSQL(fromString(mode, "hello"), -100, 3)).isEqualTo(empty);
            // a start past the last char but within the bytes
            assertThat(substringSQL(fromString(mode, "数据"), 3)).isEqualTo(empty);
            // a length past the end of multi-byte chars
            assertThat(substringSQL(fromString(mode, "数据砖头"), 3, 10))
                    .isEqualTo(fromString(mode, "砖头"));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void reverseTest(Mode mode) {
            BinaryStringData empty = fromString(mode, "");
            assertThat(reverse(fromString(mode, "hello"))).isEqualTo(fromString(mode, "olleh"));
            assertThat(reverse(fromString(mode, "中国"))).isEqualTo(fromString(mode, "国中"));
            assertThat(reverse(fromString(mode, "hello, 中国")))
                    .isEqualTo(fromString(mode, "国中 ,olleh"));
            // ASCII runs longer than a word
            assertThat(reverse(fromString(mode, "hello, world")))
                    .isEqualTo(fromString(mode, "dlrow ,olleh"));
            assertThat(reverse(fromString(mode, "hello, world 中国 hello, world")))
                    .isEqualTo(fromString(mode, "dlrow ,olleh 国中 dlrow ,olleh"));
            assertThat(reverse(empty)).isEqualTo(empty);
        }

        @Test
        void reverseOffHeap() {
            // no heap array, so the bytes are not reversed a word at a time
            assertThat(reverse(offHeap("hello, world")))
                    .isEqualTo(BinaryStringData.fromString("dlrow ,olleh"));
            assertThat(reverse(offHeap("hello, world 中国 hello")))
                    .isEqualTo(BinaryStringData.fromString("olleh 国中 dlrow ,olleh"));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void testSplit(Mode mode) {
            assertThat(
                            splitByWholeSeparatorPreserveAllTokens(
                                    fromString(mode, ""), fromString(mode, "")))
                    .isEqualTo(EMPTY_STRING_ARRAY);
            assertThat(splitByWholeSeparatorPreserveAllTokens(fromString(mode, "ab de fg"), null))
                    .isEqualTo(
                            new BinaryStringData[] {
                                fromString(mode, "ab"),
                                fromString(mode, "de"),
                                fromString(mode, "fg")
                            });
            assertThat(splitByWholeSeparatorPreserveAllTokens(fromString(mode, "ab   de fg"), null))
                    .isEqualTo(
                            new BinaryStringData[] {
                                fromString(mode, "ab"),
                                fromString(mode, ""),
                                fromString(mode, ""),
                                fromString(mode, "de"),
                                fromString(mode, "fg")
                            });
            assertThat(
                            splitByWholeSeparatorPreserveAllTokens(
                                    fromString(mode, "ab:cd:ef"), fromString(mode, ":")))
                    .isEqualTo(
                            new BinaryStringData[] {
                                fromString(mode, "ab"),
                                fromString(mode, "cd"),
                                fromString(mode, "ef")
                            });
            assertThat(
                            splitByWholeSeparatorPreserveAllTokens(
                                    fromString(mode, "ab-!-cd-!-ef"), fromString(mode, "-!-")))
                    .isEqualTo(
                            new BinaryStringData[] {
                                fromString(mode, "ab"),
                                fromString(mode, "cd"),
                                fromString(mode, "ef")
                            });
        }
    }

    @Nested
    @DisplayName("Conversion")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class Conversion {

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void toIntegralTypes(Mode mode) {
            // Test to integer.
            assertThat(toByte(fromString(mode, "123"))).isEqualTo(Byte.parseByte("123"));
            assertThat(toByte(fromString(mode, "+123"))).isEqualTo(Byte.parseByte("123"));
            assertThat(toByte(fromString(mode, "-123"))).isEqualTo(Byte.parseByte("-123"));

            assertThat(toShort(fromString(mode, "123"))).isEqualTo(Short.parseShort("123"));
            assertThat(toShort(fromString(mode, "+123"))).isEqualTo(Short.parseShort("123"));
            assertThat(toShort(fromString(mode, "-123"))).isEqualTo(Short.parseShort("-123"));

            assertThat(toInt(fromString(mode, "123"))).isEqualTo(Integer.parseInt("123"));
            assertThat(toInt(fromString(mode, "+123"))).isEqualTo(Integer.parseInt("123"));
            assertThat(toInt(fromString(mode, "-123"))).isEqualTo(Integer.parseInt("-123"));

            assertThat(toLong(fromString(mode, "1234567890")))
                    .isEqualTo(Long.parseLong("1234567890"));
            assertThat(toLong(fromString(mode, "+1234567890")))
                    .isEqualTo(Long.parseLong("+1234567890"));
            assertThat(toLong(fromString(mode, "-1234567890")))
                    .isEqualTo(Long.parseLong("-1234567890"));

            // Test decimal string to integer.
            assertThat(toInt(fromString(mode, "123.456789"))).isEqualTo(Integer.parseInt("123"));
            assertThat(toLong(fromString(mode, "123.456789"))).isEqualTo(Long.parseLong("123"));

            // Test negative cases.
            assertThatThrownBy(() -> toInt(fromString(mode, "1a3.456789")))
                    .isInstanceOf(NumberFormatException.class);
            assertThatThrownBy(() -> toInt(fromString(mode, "123.a56789")))
                    .isInstanceOf(NumberFormatException.class);
        }

        @ParameterizedTest(name = "{0}: {1}")
        @MethodSource("positiveInfinityCases")
        void castsPositiveInfinity(Mode mode, String input) {
            assertThat(toFloat(fromString(mode, input))).isEqualTo(Float.POSITIVE_INFINITY);
            assertThat(toDouble(fromString(mode, input))).isEqualTo(Double.POSITIVE_INFINITY);
        }

        @ParameterizedTest(name = "{0}: {1}")
        @MethodSource("negativeInfinityCases")
        void castsNegativeInfinity(Mode mode, String input) {
            assertThat(toFloat(fromString(mode, input))).isEqualTo(Float.NEGATIVE_INFINITY);
            assertThat(toDouble(fromString(mode, input))).isEqualTo(Double.NEGATIVE_INFINITY);
        }

        @ParameterizedTest(name = "{0}: {1}")
        @MethodSource("nanCases")
        void castsNaN(Mode mode, String input) {
            assertThat(toFloat(fromString(mode, input))).isNaN();
            assertThat(toDouble(fromString(mode, input))).isNaN();
        }

        @ParameterizedTest(name = "{0}: {1}")
        @MethodSource("invalidApproximateCases")
        void rejectsInvalidApproximate(Mode mode, String input) {
            assertThatThrownBy(() -> toFloat(fromString(mode, input)))
                    .isInstanceOf(NumberFormatException.class);
            assertThatThrownBy(() -> toDouble(fromString(mode, input)))
                    .isInstanceOf(NumberFormatException.class);
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void parsesOrdinaryDouble(Mode mode) {
            assertThat(toDouble(fromString(mode, "1.5"))).isEqualTo(1.5);
        }

        @Test
        void toNumericFromBinaryRow() {
            BinaryRowData row = new BinaryRowData(20);
            BinaryRowWriter writer = new BinaryRowWriter(row);
            writer.writeString(0, BinaryStringData.fromString("1"));
            writer.writeString(1, BinaryStringData.fromString("123"));
            writer.writeString(2, BinaryStringData.fromString("12345"));
            writer.writeString(3, BinaryStringData.fromString("123456789"));
            writer.complete();

            assertThat(toByte(((BinaryStringData) row.getString(0))))
                    .isEqualTo(Byte.parseByte("1"));
            assertThat(toShort(((BinaryStringData) row.getString(1))))
                    .isEqualTo(Short.parseShort("123"));
            assertThat(toInt(((BinaryStringData) row.getString(2))))
                    .isEqualTo(Integer.parseInt("12345"));
            assertThat(toLong(((BinaryStringData) row.getString(3))))
                    .isEqualTo(Long.parseLong("123456789"));
        }

        @ParameterizedTest(name = "{0}: {1} -> DECIMAL({2},{3})")
        @MethodSource("org.apache.flink.table.data.BinaryStringDataTest#decimalCases")
        void toDecimalFromString(Mode mode, String str, int precision, int scale) {
            assertThat(toDecimal(fromString(mode, str), precision, scale))
                    .isEqualTo(DecimalData.fromBigDecimal(new BigDecimal(str), precision, scale));
        }

        @ParameterizedTest(name = "{0}: {1}")
        @MethodSource("invalidDecimalCases")
        void rejectsInvalidDecimal(Mode mode, String input) {
            assertThatThrownBy(() -> toDecimal(fromString(mode, input), 10, 2))
                    .isInstanceOf(NumberFormatException.class);
        }

        @ParameterizedTest(name = "{0} -> DECIMAL({1},{2})")
        @MethodSource("decimalRowCases")
        void toDecimalFromBinaryRow(String str, int precision, int scale) {
            BinaryRowData row = new BinaryRowData(1);
            BinaryRowWriter writer = new BinaryRowWriter(row);
            writer.writeString(0, BinaryStringData.fromString(str));
            writer.complete();
            assertThat(toDecimal((BinaryStringData) row.getString(0), precision, scale))
                    .isEqualTo(DecimalData.fromBigDecimal(new BigDecimal(str), precision, scale));
        }

        @ParameterizedTest(name = "{0}")
        @EnumSource(Mode.class)
        void testToUpperLowerCase(Mode mode) {
            assertThat(fromString(mode, "我是中国人").toLowerCase())
                    .isEqualTo(fromString(mode, "我是中国人"));
            assertThat(fromString(mode, "我是中国人").toUpperCase())
                    .isEqualTo(fromString(mode, "我是中国人"));

            assertThat(fromString(mode, "aBcDeFg").toLowerCase())
                    .isEqualTo(fromString(mode, "abcdefg"));
            assertThat(fromString(mode, "aBcDeFg").toUpperCase())
                    .isEqualTo(fromString(mode, "ABCDEFG"));

            assertThat(fromString(mode, "!@#$%^*").toLowerCase())
                    .isEqualTo(fromString(mode, "!@#$%^*"));
            assertThat(fromString(mode, "!@#$%^*").toLowerCase())
                    .isEqualTo(fromString(mode, "!@#$%^*"));

            // longer than a word, so that whole words and a tail are flipped
            assertThat(fromString(mode, "Hello, World! 123 abcXYZabc").toUpperCase())
                    .isEqualTo(fromString(mode, "HELLO, WORLD! 123 ABCXYZABC"));
            assertThat(fromString(mode, "Hello, World! 123 abcXYZabc").toLowerCase())
                    .isEqualTo(fromString(mode, "hello, world! 123 abcxyzabc"));
            // non-ASCII after a whole word
            assertThat(fromString(mode, "Hello, World! é").toUpperCase())
                    .isEqualTo(fromString(mode, "HELLO, WORLD! É"));
            assertThat(fromString(mode, "Hello, World! É").toLowerCase())
                    .isEqualTo(fromString(mode, "hello, world! é"));
            // Test composite in BinaryRowData.
            BinaryRowData row = new BinaryRowData(20);
            BinaryRowWriter writer = new BinaryRowWriter(row);
            writer.writeString(0, BinaryStringData.fromString("a"));
            writer.writeString(1, BinaryStringData.fromString("我是中国人"));
            writer.writeString(3, BinaryStringData.fromString("aBcDeFg"));
            writer.writeString(5, BinaryStringData.fromString("!@#$%^*"));
            writer.complete();

            assertThat(((BinaryStringData) row.getString(0)).toUpperCase())
                    .isEqualTo(fromString(mode, "A"));
            assertThat(((BinaryStringData) row.getString(1)).toUpperCase())
                    .isEqualTo(fromString(mode, "我是中国人"));
            assertThat(((BinaryStringData) row.getString(1)).toLowerCase())
                    .isEqualTo(fromString(mode, "我是中国人"));
            assertThat(((BinaryStringData) row.getString(3)).toUpperCase())
                    .isEqualTo(fromString(mode, "ABCDEFG"));
            assertThat(((BinaryStringData) row.getString(3)).toLowerCase())
                    .isEqualTo(fromString(mode, "abcdefg"));
            assertThat(((BinaryStringData) row.getString(5)).toUpperCase())
                    .isEqualTo(fromString(mode, "!@#$%^*"));
            assertThat(((BinaryStringData) row.getString(5)).toLowerCase())
                    .isEqualTo(fromString(mode, "!@#$%^*"));
        }

        private Stream<Arguments> decimalRowCases() {
            return DECIMAL_CASES.stream().map(c -> arguments(c.str, c.precision, c.scale));
        }

        private Stream<Arguments> invalidDecimalCases() {
            return withModes(
                    "12a", "1.5%", "1e2x", "a", ".", "a1", "-", "+", "", "12e", "12e+", "1.2.3");
        }

        private Stream<Arguments> positiveInfinityCases() {
            return withModes("Infinity", "infinity", "INF", "inf", "+inf");
        }

        private Stream<Arguments> negativeInfinityCases() {
            return withModes("-Infinity", "-infinity", "-INF", "  -inf  ", "  -infinity  ");
        }

        private Stream<Arguments> nanCases() {
            return withModes("NaN", "nan", "NAN");
        }

        private Stream<Arguments> invalidApproximateCases() {
            return withModes("-nan", "-   Infinity");
        }
    }

    @Nested
    @DisplayName("Encoding")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class Encoding {

        @Test
        void testEncodeWithIllegalCharacter() {

            // This char array contains illegal characters, such as the lone surrogate 55357.
            // The JDK replaces such characters with '?' when encoding to UTF-8, which
            // StringUtf8Utils#encodeUTF8 should follow.
            char[] chars =
                    new char[] {
                        20122, 40635, 124, 38271, 34966, 124, 36830, 34915, 35033, 124, 55357, 124,
                        56407
                    };

            String str = new String(chars);

            assertThat(StringUtf8Utils.encodeUTF8(str)).isEqualTo(str.getBytes(UTF_8));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("utf8Decoders")
        void testDecodeWithIllegalUtf8Bytes(String name, Utf8Decoder decoder) {

            // illegal utf-8 bytes
            byte[] bytes =
                    new byte[] {
                        (byte) 20122,
                        (byte) 40635,
                        124,
                        (byte) 38271,
                        (byte) 34966,
                        124,
                        (byte) 36830,
                        (byte) 34915,
                        (byte) 35033,
                        124,
                        (byte) 55357,
                        124,
                        (byte) 56407
                    };

            String str = new String(bytes, StandardCharsets.UTF_8);
            assertThat(decoder.decode(bytes)).isEqualTo(str);
        }

        @ParameterizedTest
        @ValueSource(
                ints = {
                    0x80,
                    0x9F,
                    0xBF, // Skip continuation bytes
                    0xC0,
                    0xC2, // 0xC0..0xC1 - disallowed in UTF-8
                    // 0xF5..0xFF - disallowed in UTF-8
                    0xF5,
                    0xF6,
                    0xF7,
                    0xF8,
                    0xF9,
                    0xFA,
                    0xFB,
                    0xFC,
                    0xFD,
                    0xFE,
                    0xFF
                })
        void skipWrongFirstByte(int wrongFirstByte) {
            assertThat(fromBytes(new byte[] {(byte) wrongFirstByte}).numChars()).isEqualTo(1);
        }

        @Test
        void testEncodeUnpairedSurrogateProducesQuestionMark() {
            // Unpaired surrogates aren't representable in UTF-8; the JDK encoder substitutes '?'
            // (0x3F).
            assertThat(StringUtf8Utils.encodeUTF8("a\uD800b"))
                    .containsExactly((byte) 'a', (byte) '?', (byte) 'b');
            assertThat(StringUtf8Utils.encodeUTF8("a\uD800"))
                    .containsExactly((byte) 'a', (byte) '?');
            assertThat(StringUtf8Utils.encodeUTF8("a\uDC00b"))
                    .containsExactly((byte) 'a', (byte) '?', (byte) 'b');
        }

        @Test
        void testDecodeMalformedUtf8UsesReplacementChar() {
            // Malformed UTF-8 (0xC3 lead + non-continuation byte; stray continuation 0x80) ->
            // U+FFFD.
            byte[] bytes = {(byte) 'a', (byte) 0xC3, (byte) 'b', (byte) 0x80, (byte) 'c'};
            String expected = "a�b�c";
            assertThat(new String(bytes, StandardCharsets.UTF_8)).isEqualTo(expected);

            assertThat(StringUtf8Utils.decodeUTF8(bytes, 0, bytes.length)).isEqualTo(expected);
            assertThat(
                            StringUtf8Utils.decodeUTF8(
                                    MemorySegmentFactory.wrap(bytes), 0, bytes.length))
                    .isEqualTo(expected);
            assertThat(BinaryStringData.fromBytes(bytes).toString()).isEqualTo(expected);
        }

        private Stream<Arguments> utf8Decoders() {
            return Stream.of(
                    arguments(
                            "byte[]",
                            (Utf8Decoder)
                                    bytes -> StringUtf8Utils.decodeUTF8(bytes, 0, bytes.length)),
                    arguments(
                            "segment",
                            (Utf8Decoder)
                                    bytes ->
                                            StringUtf8Utils.decodeUTF8(
                                                    MemorySegmentFactory.wrap(bytes),
                                                    0,
                                                    bytes.length)),
                    arguments(
                            "segment at offset",
                            (Utf8Decoder)
                                    bytes -> {
                                        byte[] padded = new byte[bytes.length + 5];
                                        System.arraycopy(bytes, 0, padded, 5, bytes.length);
                                        return StringUtf8Utils.decodeUTF8(
                                                MemorySegmentFactory.wrap(padded), 5, bytes.length);
                                    }));
        }
    }
}
