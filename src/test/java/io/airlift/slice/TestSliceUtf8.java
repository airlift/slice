/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.airlift.slice;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.stream.IntStream;

import static com.google.common.primitives.Bytes.concat;
import static io.airlift.slice.SliceUtf8.codePointByteLengths;
import static io.airlift.slice.SliceUtf8.codePointToUtf8;
import static io.airlift.slice.SliceUtf8.compareUtf16BE;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.fixInvalidUtf8;
import static io.airlift.slice.SliceUtf8.fromCodePoints;
import static io.airlift.slice.SliceUtf8.getCodePointAt;
import static io.airlift.slice.SliceUtf8.getCodePointBefore;
import static io.airlift.slice.SliceUtf8.isAscii;
import static io.airlift.slice.SliceUtf8.isAsciiSwar;
import static io.airlift.slice.SliceUtf8.isUtf8;
import static io.airlift.slice.SliceUtf8.leftTrim;
import static io.airlift.slice.SliceUtf8.lengthOfCodePoint;
import static io.airlift.slice.SliceUtf8.lengthOfCodePointFromStartByte;
import static io.airlift.slice.SliceUtf8.lengthOfCodePointSafe;
import static io.airlift.slice.SliceUtf8.offsetOfCodePoint;
import static io.airlift.slice.SliceUtf8.reverse;
import static io.airlift.slice.SliceUtf8.rightTrim;
import static io.airlift.slice.SliceUtf8.setCodePointAt;
import static io.airlift.slice.SliceUtf8.substring;
import static io.airlift.slice.SliceUtf8.toCodePoints;
import static io.airlift.slice.SliceUtf8.toLowerCase;
import static io.airlift.slice.SliceUtf8.toTitleCase;
import static io.airlift.slice.SliceUtf8.toUpperCase;
import static io.airlift.slice.SliceUtf8.trim;
import static io.airlift.slice.SliceUtf8.tryGetCodePointAt;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static java.lang.Character.MAX_CODE_POINT;
import static java.lang.Character.MIN_SURROGATE;
import static java.lang.Character.SURROGATE;
import static java.lang.Character.getType;
import static java.lang.Integer.signum;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.IntStream.concat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

public class TestSliceUtf8
{
    private static final int[] ASCII_CODE_POINTS;
    private static final String STRING_ASCII_CODE_POINTS;
    private static final int[] ALL_CODE_POINTS;
    private static final String STRING_ALL_CODE_POINTS;
    private static final int[] WHITESPACE_CODE_POINTS;
    private static final int[] ALL_CODE_POINTS_RANDOM;
    private static final String STRING_ALL_CODE_POINTS_RANDOM;

    private static final byte START_1_BYTE = (byte) 0b0111_1111;
    private static final byte CONTINUATION_BYTE = (byte) 0b1011_1111;
    private static final byte START_2_BYTE = (byte) 0b1101_1111;
    private static final byte START_3_BYTE = (byte) 0b1110_1111;
    private static final byte START_4_BYTE = (byte) 0b1111_0111;
    private static final byte START_5_BYTE = (byte) 0b1111_1011;
    private static final byte START_6_BYTE = (byte) 0b1111_1101;
    private static final byte INVALID_FE_BYTE = (byte) 0b11111110;
    private static final byte INVALID_FF_BYTE = (byte) 0b11111111;
    private static final byte X_CHAR = (byte) 'X';

    private static final List<byte[]> INVALID_SEQUENCES;

    static {
        ASCII_CODE_POINTS = IntStream.rangeClosed(0, 0x7F)
                .toArray();
        STRING_ASCII_CODE_POINTS = new String(ASCII_CODE_POINTS, 0, ASCII_CODE_POINTS.length);

        ALL_CODE_POINTS = IntStream.rangeClosed(0, MAX_CODE_POINT)
                .filter(codePoint -> getType(codePoint) != SURROGATE)
                .toArray();
        STRING_ALL_CODE_POINTS = new String(ALL_CODE_POINTS, 0, ALL_CODE_POINTS.length);
        WHITESPACE_CODE_POINTS = IntStream.rangeClosed(0, MAX_CODE_POINT)
                .filter(Character::isWhitespace)
                .toArray();

        ALL_CODE_POINTS_RANDOM = Arrays.copyOf(ALL_CODE_POINTS, ALL_CODE_POINTS.length);
        Collections.shuffle(List.of(ALL_CODE_POINTS_RANDOM));
        STRING_ALL_CODE_POINTS_RANDOM = new String(ALL_CODE_POINTS_RANDOM, 0, ALL_CODE_POINTS_RANDOM.length);

        ImmutableList.Builder<byte[]> invalidSequences = ImmutableList.builder();
        invalidSequences.add(new byte[] {CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_2_BYTE});
        invalidSequences.add(new byte[] {START_3_BYTE});
        invalidSequences.add(new byte[] {START_3_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_4_BYTE});
        invalidSequences.add(new byte[] {START_4_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        // 4 byte sequence is limited to 10FFFF
        invalidSequences.add(new byte[] {START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_5_BYTE});
        invalidSequences.add(new byte[] {START_5_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE});
        invalidSequences.add(new byte[] {INVALID_FF_BYTE});

        // min and max surrogate characters
        invalidSequences.add(new byte[] {(byte) 0b11101101, (byte) 0xA0, (byte) 0x80});
        invalidSequences.add(new byte[] {(byte) 0b11101101, (byte) 0xBF, (byte) 0xBF});

        // check overlong encoding
        invalidSequences.add(new byte[] {(byte) 0b11000000, (byte) 0xAF}); // 2-byte encoding of 0x2F
        invalidSequences.add(new byte[] {(byte) 0b11000001, (byte) 0xBF}); // 2-byte encoding of 0x7F
        invalidSequences.add(new byte[] {(byte) 0b11100000, (byte) 0x81, (byte) 0xBF}); // 3-byte encoding of 0x7F
        invalidSequences.add(new byte[] {(byte) 0b11100000, (byte) 0x90, (byte) 0x80}); // 3-byte encoding of 0x400
        invalidSequences.add(new byte[] {(byte) 0b11100000, (byte) 0x9F, (byte) 0xBF}); // 3-byte encoding of 0x7FF
        invalidSequences.add(new byte[] {(byte) 0b11110000, (byte) 0x8D, (byte) 0xA0, (byte) 0x80}); // 4-byte encoding of 0xD800
        invalidSequences.add(new byte[] {(byte) 0b11110000, (byte) 0x8D, (byte) 0xBF, (byte) 0xBF}); // 4-byte encoding of 0xDFFF
        invalidSequences.add(new byte[] {(byte) 0b11110000, (byte) 0x8F, (byte) 0xBF, (byte) 0xBF}); // 4-byte encoding of 0xFFFF

        INVALID_SEQUENCES = invalidSequences.build();
    }

    private static final int[] UTF_16_BOUNDARY_CODE_POINTS = new int[] {0x0000, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x10FFFF};
    private static final int[] UTF_16_TESTING_CODE_POINTS;

    static {
        Random random = new Random(0);
        IntStream utf16TestCodePoints = IntStream.of(UTF_16_BOUNDARY_CODE_POINTS);
        utf16TestCodePoints = concat(utf16TestCodePoints, random.ints(200, 0x0000, 0xD800));
        utf16TestCodePoints = concat(utf16TestCodePoints, random.ints(200, 0xE000, 0x10000));
        utf16TestCodePoints = concat(utf16TestCodePoints, random.ints(200, 0x10000, 0x110000));
        UTF_16_TESTING_CODE_POINTS = utf16TestCodePoints.toArray();
    }

    private static final String STRING_EMPTY = "";
    private static final String STRING_HELLO = "hello";
    private static final String STRING_QUADRATICALLY = "Quadratically";
    private static final String STRING_OESTERREICH = "\u00D6sterreich";
    private static final String STRING_DULIOE_DULIOE = "Duli\u00F6 duli\u00F6";
    private static final String STRING_FAITH_HOPE_LOVE = "\u4FE1\u5FF5,\u7231,\u5E0C\u671B";
    private static final String STRING_NAIVE = "na\u00EFve";
    private static final String STRING_OO = "\uD801\uDC2Dend";
    // length increase when cast to lower case, and ends with invalid character
    private static final byte[] INVALID_SEQUENCE_TO_LOWER_EXPANDS = new byte[] {(byte) 0xC8, (byte) 0xBA, (byte) 0xFF};

    private static final byte[] INVALID_UTF8_1 = new byte[] {-127};
    private static final byte[] INVALID_UTF8_2 = new byte[] {50, -127, 52, 50};

    private static final byte[] EM_SPACE_SURROUNDED_BY_CONTINUATION_BYTE =
            new byte[] {CONTINUATION_BYTE, (byte) 0xE2, (byte) 0x80, (byte) 0x83, CONTINUATION_BYTE};

    @Test
    public void testCodePointCount()
    {
        assertCodePointCount(STRING_EMPTY);
        assertCodePointCount(STRING_HELLO);
        assertCodePointCount(STRING_QUADRATICALLY);
        assertCodePointCount(STRING_OESTERREICH);
        assertCodePointCount(STRING_DULIOE_DULIOE);
        assertCodePointCount(STRING_FAITH_HOPE_LOVE);
        assertCodePointCount(STRING_NAIVE);
        assertCodePointCount(STRING_OO);
        assertCodePointCount(STRING_ASCII_CODE_POINTS);
        assertCodePointCount(STRING_ALL_CODE_POINTS);
        assertCodePointCount(STRING_ALL_CODE_POINTS_RANDOM);

        assertThat(countCodePoints(wrappedBuffer(START_1_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(START_2_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(START_3_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(START_4_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(START_5_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(START_6_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(INVALID_FE_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(INVALID_FF_BYTE))).isEqualTo(1);
        assertThat(countCodePoints(wrappedBuffer(CONTINUATION_BYTE))).isEqualTo(0);
    }

    @Test
    public void testCodePointCountRange()
    {
        Slice utf8 = utf8Slice("€é€😀😀😀");
        for (int offset = 0; offset <= utf8.length(); offset++) {
            for (int length = 0; length <= utf8.length() - offset; length++) {
                assertThat(countCodePoints(utf8, offset, length))
                        .isEqualTo(countCodePoints(utf8.slice(offset, length)));
            }
        }
    }

    @Test
    public void testByteArrayOverloadsMatchSlice()
    {
        Slice utf8 = utf8Slice(" \tAé😀Z\n ");
        byte[] bytes = utf8.getBytes();

        byte[] padded = concat(new byte[] {'#'}, bytes, new byte[] {'!'});
        int offset = 1;
        int length = bytes.length;
        Slice view = wrappedBuffer(padded, offset, length);

        assertThat(isAscii(padded, offset, length)).isEqualTo(isAscii(view));
        assertThat(countCodePoints(padded, offset, length)).isEqualTo(countCodePoints(view));
        assertThat(countCodePoints(padded, offset + 1, length - 2)).isEqualTo(countCodePoints(view, 1, length - 2));

        assertThat(substring(padded, offset, length, 1, 3)).isEqualTo(substring(view, 1, 3));
        assertThat(reverse(padded, offset, length)).isEqualTo(reverse(view));

        Slice other = utf8Slice(" \tAé😀Y\n ");
        assertThat(compareUtf16BE(padded, offset, length, other.byteArray(), other.byteArrayOffset(), other.length()))
                .isEqualTo(compareUtf16BE(view, other));

        assertThat(toLowerCase(padded, offset, length)).isEqualTo(toLowerCase(view));
        assertThat(toUpperCase(padded, offset, length)).isEqualTo(toUpperCase(view));

        int[] trimCodePoints = new int[] {' ', '\t', '\n'};
        assertThat(leftTrim(padded, offset, length)).isEqualTo(leftTrim(view));
        assertThat(leftTrim(padded, offset, length, trimCodePoints)).isEqualTo(leftTrim(view, trimCodePoints));
        assertThat(rightTrim(padded, offset, length)).isEqualTo(rightTrim(view));
        assertThat(rightTrim(padded, offset, length, trimCodePoints)).isEqualTo(rightTrim(view, trimCodePoints));
        assertThat(trim(padded, offset, length)).isEqualTo(trim(view));
        assertThat(trim(padded, offset, length, trimCodePoints)).isEqualTo(trim(view, trimCodePoints));

        byte[] invalid = concat(new byte[] {'x'}, INVALID_UTF8_2, new byte[] {'y'});
        assertThat(fixInvalidUtf8(invalid, 1, INVALID_UTF8_2.length)).isEqualTo(fixInvalidUtf8(wrappedBuffer(INVALID_UTF8_2)));
        assertThat(fixInvalidUtf8(invalid, 1, INVALID_UTF8_2.length, java.util.OptionalInt.empty()))
                .isEqualTo(fixInvalidUtf8(wrappedBuffer(INVALID_UTF8_2), java.util.OptionalInt.empty()));
        assertThat(fixInvalidUtf8(invalid, 1, INVALID_UTF8_2.length, java.util.OptionalInt.of('?')))
                .isEqualTo(fixInvalidUtf8(wrappedBuffer(INVALID_UTF8_2), java.util.OptionalInt.of('?')));

        int position = offsetOfCodePoint(view, 3);
        assertThat(tryGetCodePointAt(padded, offset, length, position)).isEqualTo(tryGetCodePointAt(view, position));
        assertThat(offsetOfCodePoint(padded, offset, length, 3)).isEqualTo(offsetOfCodePoint(view, 3));
        assertThat(offsetOfCodePoint(padded, offset, length, 2, 2)).isEqualTo(offsetOfCodePoint(view, 2, 2));
        assertThat(lengthOfCodePoint(padded, offset, length, position)).isEqualTo(lengthOfCodePoint(view, position));
        assertThat(lengthOfCodePointSafe(padded, offset, length, position)).isEqualTo(lengthOfCodePointSafe(view, position));
        assertThat(getCodePointAt(padded, offset, length, position)).isEqualTo(getCodePointAt(view, position));

        int nextPosition = position + lengthOfCodePoint(view, position);
        assertThat(getCodePointBefore(padded, offset, length, nextPosition)).isEqualTo(getCodePointBefore(view, nextPosition));

        Slice sliceTarget = Slices.allocate(8);
        byte[] byteArrayTarget = new byte[8];
        int sliceWritten = setCodePointAt(0x1F600, sliceTarget, 0);
        int arrayWritten = setCodePointAt(0x1F600, byteArrayTarget, 0, byteArrayTarget.length, 0);
        assertThat(arrayWritten).isEqualTo(sliceWritten);
        assertThat(wrappedBuffer(byteArrayTarget, 0, arrayWritten)).isEqualTo(sliceTarget.slice(0, sliceWritten));

        assertThat(toCodePoints(padded, offset, length)).isEqualTo(toCodePoints(view));
        assertThat(codePointByteLengths(padded, offset, length)).isEqualTo(codePointByteLengths(view));
        assertThat(fromCodePoints(toCodePoints(view))).isEqualTo(view);
    }

    @Test
    public void testToCodePoints()
    {
        assertToCodePoints(STRING_EMPTY);
        assertToCodePoints(STRING_HELLO);
        assertToCodePoints(STRING_OESTERREICH);
        assertToCodePoints(STRING_DULIOE_DULIOE);
        assertToCodePoints(STRING_FAITH_HOPE_LOVE);
        assertToCodePoints(STRING_OO);
        assertToCodePoints(STRING_ASCII_CODE_POINTS);
        assertToCodePoints(STRING_ALL_CODE_POINTS_RANDOM);
    }

    private static void assertToCodePoints(String value)
    {
        Slice utf8 = utf8Slice(value);
        int[] expectedCodePoints = value.codePoints().toArray();
        assertThat(toCodePoints(utf8)).isEqualTo(expectedCodePoints);
    }

    @Test
    public void testFromCodePoints()
    {
        assertFromCodePoints(STRING_EMPTY);
        assertFromCodePoints(STRING_HELLO);
        assertFromCodePoints(STRING_OESTERREICH);
        assertFromCodePoints(STRING_DULIOE_DULIOE);
        assertFromCodePoints(STRING_FAITH_HOPE_LOVE);
        assertFromCodePoints(STRING_OO);
        assertFromCodePoints(STRING_ASCII_CODE_POINTS);
        assertFromCodePoints(STRING_ALL_CODE_POINTS_RANDOM);
    }

    @Test
    public void testFromCodePointsEncodesUtf8ByteWidths()
    {
        int[] codePoints = new int[] {
                0x0024,   // $
                0x00A2,   // ¢
                0x20AC,   // €
                0x10348,  // 𐍈
        };

        byte[] expectedUtf8 = new byte[] {
                0x24,
                (byte) 0xC2, (byte) 0xA2,
                (byte) 0xE2, (byte) 0x82, (byte) 0xAC,
                (byte) 0xF0, (byte) 0x90, (byte) 0x8D, (byte) 0x88,
        };

        assertThat(fromCodePoints(codePoints)).isEqualTo(wrappedBuffer(expectedUtf8));
    }

    private static void assertFromCodePoints(String value)
    {
        Slice utf8 = utf8Slice(value);
        int[] codePoints = value.codePoints().toArray();
        assertThat(fromCodePoints(codePoints)).isEqualTo(utf8);
    }

    @Test
    public void testToCodePointsInvalidUtf8()
    {
        assertThatThrownBy(() -> toCodePoints(wrappedBuffer(INVALID_UTF8_2)))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessageContaining("Invalid UTF-8 sequence at position");
    }

    @Test
    public void testCodePointByteLengths()
    {
        assertCodePointByteLengths(STRING_EMPTY);
        assertCodePointByteLengths(STRING_HELLO);
        assertCodePointByteLengths(STRING_OESTERREICH);
        assertCodePointByteLengths(STRING_DULIOE_DULIOE);
        assertCodePointByteLengths(STRING_FAITH_HOPE_LOVE);
        assertCodePointByteLengths(STRING_OO);
        assertCodePointByteLengths(STRING_ASCII_CODE_POINTS);
        assertCodePointByteLengths(STRING_ALL_CODE_POINTS_RANDOM);
        assertCodePointByteLengths("a".repeat(1024) + "é");
        assertCodePointByteLengths("é".repeat(513));
    }

    @Test
    public void testCodePointByteLengthsForAsciiAreIndependent()
    {
        for (int length : new int[] {1, 63, 64, 4095, 4096, 4097}) {
            Slice text = utf8Slice("a".repeat(length));
            byte[] lengths = codePointByteLengths(text);
            assertThat(lengths).as("length=%d", length).hasSize(length).containsOnly((byte) 1);
            Arrays.fill(lengths, (byte) 0);
            assertThat(codePointByteLengths(text)).as("length=%d", length).hasSize(length).containsOnly((byte) 1);
        }
    }

    @Test
    public void testCodePointByteLengthsAtWordDecoderThreshold()
    {
        for (int length : new int[] {127, 128, 129}) {
            String text = "éA🌍B".repeat(length / 8) + "a".repeat(length % 8);
            assertCodePointByteLengths(text);
            assertByteLengthsMatchScalar(concat(text.getBytes(UTF_8), new byte[] {START_2_BYTE}));
            assertCodePointByteLengths("中".repeat(length / 3) + "a".repeat(length % 3));
        }
    }

    @Test
    public void testCodePointByteLengthsForFourByteSequences()
    {
        for (int count : new int[] {0, 1, 2, 3, 4, 7, 8, 63, 64, 128}) {
            String prefix = "😀🌍🚀".repeat(count);
            for (String suffix : List.of("", "🌟", "abcd", "abcd😀🌍", "éø😀", "中a🌍")) {
                String text = prefix + suffix;
                byte[] bytes = text.getBytes(UTF_8);
                Slice view = wrappedBuffer(concat(new byte[] {1}, bytes, new byte[] {CONTINUATION_BYTE}), 1, bytes.length);
                assertCodePointByteLengths(view, text, "count=%d suffix=%s".formatted(count, suffix));
            }
        }
    }

    private static void assertCodePointByteLengths(String value)
    {
        assertCodePointByteLengths(utf8Slice(value), value, "length=" + value.length());
    }

    private static void assertCodePointByteLengths(Slice utf8, String value, String description)
    {
        int[] codePoints = value.codePoints().toArray();
        byte[] expectedLengths = new byte[codePoints.length];
        for (int index = 0; index < codePoints.length; index++) {
            expectedLengths[index] = (byte) lengthOfCodePoint(codePoints[index]);
        }
        assertThat(codePointByteLengths(utf8)).as(description).isEqualTo(expectedLengths);
    }

    @Test
    public void testCodePointByteLengthsForMixedWords()
    {
        assertMixedWords("", Long.BYTES);
    }

    // Generate every combination of sequence widths that fills a word, then shift
    // each combination across the word boundary.
    private static void assertMixedWords(String word, int remaining)
    {
        if (remaining > 0) {
            for (int width = 1; width <= Math.min(4, remaining); width++) {
                String character = switch (width) {
                    case 1 -> Character.toString('a' + remaining);
                    case 2 -> Character.toString('é' + remaining);
                    case 3 -> "中";
                    case 4 -> "😀";
                    default -> throw new AssertionError(width);
                };
                assertMixedWords(word + character, remaining - width);
            }
            return;
        }

        for (int prefix = 0; prefix < Long.BYTES; prefix++) {
            String text = "a".repeat(prefix) + word.repeat(128);
            assertCodePointByteLengths(utf8Slice(text), text, "prefix=%d word=%s".formatted(prefix, word));
        }
    }

    @Test
    public void testCodePointByteLengthsAcrossRuns()
    {
        for (int prefix = 0; prefix < 16; prefix++) {
            for (int count : new int[] {1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 64, 129}) {
                String text = "a".repeat(prefix) + "éøßλ".repeat(count) + "中文".repeat(count) + "abcdefgh".repeat(count) + "😀🌍".repeat(count);
                byte[] bytes = text.getBytes(UTF_8);
                // Include ranges ending at the array boundary so overreads fail.
                byte[] padding = prefix == 0 ? new byte[0] : new byte[] {CONTINUATION_BYTE};
                byte[] padded = concat(new byte[] {INVALID_FF_BYTE, 1, 2}, bytes, padding);
                Slice view = wrappedBuffer(padded, 3, bytes.length);
                assertCodePointByteLengths(view, text, "prefix=%d count=%d".formatted(prefix, count));
            }
        }
    }

    @Test
    public void testCodePointByteLengthsForInvalidSequencesAcrossRuns()
    {
        byte[] ascii = "abcdefgh".repeat(128).getBytes(UTF_8);
        byte[] twoByte = "éøßλ".repeat(128).getBytes(UTF_8);
        for (byte[] invalid : INVALID_SEQUENCES) {
            for (int prefix = 0; prefix < Long.BYTES; prefix++) {
                byte[] bytes = concat("a".repeat(prefix).getBytes(UTF_8), invalid, ascii);
                assertByteLengthsMatchScalar(bytes);
            }
        }

        // The last lead in a word requires a continuation even if the next word is all ASCII.
        assertByteLengthsMatchScalar(concat("éa😀b".repeat(3).getBytes(UTF_8), new byte[] {(byte) 0xC2, X_CHAR}, ascii));

        byte[] truncated = concat(ascii, twoByte, new byte[] {START_2_BYTE, CONTINUATION_BYTE});
        assertThatThrownBy(() -> codePointByteLengths(truncated, 1, truncated.length - 2))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Invalid UTF-8 sequence at position %d", ascii.length + twoByte.length - 1);

        // A bad byte after a split sequence must still report its offset within the view.
        for (int prefix = 0; prefix < Long.BYTES; prefix++) {
            byte[] valid = ("éa😀b" + "中文".repeat(7) + "a".repeat(prefix) + "😀").getBytes(UTF_8);
            byte[] malformed = concat(new byte[] {1}, valid, new byte[] {CONTINUATION_BYTE}, ascii);
            assertThatThrownBy(() -> codePointByteLengths(malformed, 1, malformed.length - 1))
                    .as("prefix=%d", prefix)
                    .isInstanceOf(InvalidUtf8Exception.class)
                    .hasMessage("Invalid UTF-8 sequence at position " + valid.length);
        }
    }

    // The original scalar decoder takes the width solely from the start byte, including
    // five- and six-byte leads, and skips that many bytes without checking continuations.
    private static void assertByteLengthsMatchScalar(byte[] bytes)
    {
        byte[] expected = new byte[bytes.length];
        int count = 0;
        int position = 0;
        while (position < bytes.length) {
            int leadingOnes = Integer.numberOfLeadingZeros(~(bytes[position] << 24));
            int width = Math.max(1, leadingOnes);
            if (leadingOnes == 1 || width > 6 || width > bytes.length - position) {
                assertThatThrownBy(() -> codePointByteLengths(bytes, 0, bytes.length))
                        .as("input=%s", HexFormat.of().formatHex(bytes))
                        .isInstanceOf(InvalidUtf8Exception.class)
                        .hasMessage("Invalid UTF-8 sequence at position %d", position);
                return;
            }
            expected[count++] = (byte) width;
            position += width;
        }
        assertThat(codePointByteLengths(bytes, 0, bytes.length))
                .as("input=%s", HexFormat.of().formatHex(bytes))
                .isEqualTo(Arrays.copyOf(expected, count));
    }

    @Test
    public void testFromCodePointsInvalid()
    {
        assertThatThrownBy(() -> fromCodePoints(new int[] {-1}))
                .isInstanceOf(InvalidCodePointException.class);
        assertThatThrownBy(() -> fromCodePoints(new int[] {MIN_SURROGATE}))
                .isInstanceOf(InvalidCodePointException.class);
        assertThatThrownBy(() -> fromCodePoints(new int[] {MAX_CODE_POINT + 1}))
                .isInstanceOf(InvalidCodePointException.class);
    }

    private static void assertCodePointCount(String string)
    {
        assertThat(countCodePoints(utf8Slice(string))).isEqualTo(string.codePoints().count());
    }

    @Test
    public void testOffsetByCodePoints()
    {
        assertThat(offsetOfCodePoint(EMPTY_SLICE, 0)).isEqualTo(-1);
        assertOffsetByCodePoints(STRING_HELLO);
        assertOffsetByCodePoints(STRING_QUADRATICALLY);
        assertOffsetByCodePoints(STRING_OESTERREICH);
        assertOffsetByCodePoints(STRING_DULIOE_DULIOE);
        assertOffsetByCodePoints(STRING_FAITH_HOPE_LOVE);
        assertOffsetByCodePoints(STRING_NAIVE);
        assertOffsetByCodePoints(STRING_OO);
        assertOffsetByCodePoints(STRING_ASCII_CODE_POINTS);
        assertOffsetByCodePoints(STRING_ALL_CODE_POINTS);
        assertOffsetByCodePoints(STRING_ALL_CODE_POINTS_RANDOM);

        // test a wide range of values to ensure there is no over read
        for (int codePointCount = 0; codePointCount < 64; codePointCount++) {
            for (int length = 0; length < 64; length++) {
                for (int position = 0; position < length + 1; position++) {
                    offsetOfCodePoint(utf8Slice("€".repeat(length)), position, codePointCount);
                }
            }
        }
    }

    private static void assertOffsetByCodePoints(String string)
    {
        Slice utf8 = utf8Slice(string);

        int codePoints = (int) string.codePoints().count();
        int lastIndex = 0;
        int characterIndex = 0;
        for (int codePointIndex = 0; codePointIndex < codePoints; codePointIndex++) {
            int expectedIndex = 0;

            // calculate the expected index by searching forward from the last index
            if (codePointIndex > 0) {
                expectedIndex = lastIndex + lengthOfCodePoint(string.codePointAt(characterIndex));
                characterIndex = string.offsetByCodePoints(characterIndex, 1);
            }
            // avoid n^2 performance for large test string
            if (codePointIndex < 10000) {
                assertThat(offsetOfCodePoint(utf8, codePointIndex)).isEqualTo(expectedIndex);
            }

            if (codePointIndex > 0) {
                assertThat(offsetOfCodePoint(utf8, lastIndex, 1)).isEqualTo(expectedIndex);
            }
            lastIndex = expectedIndex;
        }
        assertThat(offsetOfCodePoint(utf8Slice(string), codePoints)).isEqualTo(-1);
    }

    @Test
    public void testSubstring()
    {
        assertSubstring(STRING_HELLO);
        assertSubstring(STRING_QUADRATICALLY);
        assertSubstring(STRING_OESTERREICH);
        assertSubstring(STRING_DULIOE_DULIOE);
        assertSubstring(STRING_FAITH_HOPE_LOVE);
        assertSubstring(STRING_NAIVE);
        assertSubstring(STRING_OO);
        assertSubstring(STRING_ASCII_CODE_POINTS);
        // substring test over all code points takes too long, so only run it on the tail
        // that has the largest code points
        assertSubstring(new String(ALL_CODE_POINTS, ALL_CODE_POINTS.length - 500, 500));
    }

    private static void assertSubstring(String string)
    {
        Slice utf8 = utf8Slice(string);

        int[] codePoints = string.codePoints().toArray();
        for (int start = 0; start < codePoints.length / 2; start++) {
            int count = Math.min(20, codePoints.length - start - start - 1);
            Slice actual = substring(utf8, start, count);
            Slice expected = wrappedBuffer(new String(codePoints, start, count).getBytes(UTF_8));
            assertThat(actual).isEqualTo(expected);
        }
        assertThat(substring(utf8, 0, codePoints.length)).isEqualTo(utf8);
        assertThat(substring(utf8, 0, 0)).isEqualTo(EMPTY_SLICE);
    }

    @Test
    public void testSubstringInvalidStart()
    {
        assertThatThrownBy(() -> substring(utf8Slice(STRING_HELLO), 10, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("UTF-8 does not contain 10 code points");
    }

    @Test
    public void testSubstringInvalidLength()
    {
        assertThatThrownBy(() -> substring(utf8Slice(STRING_HELLO), 0, 7))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("UTF-8 does not contain 7 code points");
    }

    @Test
    public void testSubstringInvalidUtf8()
    {
        assertThatThrownBy(() -> substring(wrappedBuffer((byte) 'f', (byte) 'o', (byte) 'o', START_3_BYTE, CONTINUATION_BYTE), 0, 4))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("UTF-8 is not well formed");
    }

    @Test
    public void testReverse()
    {
        assertReverse(STRING_HELLO);
        assertReverse(STRING_QUADRATICALLY);
        assertReverse(STRING_OESTERREICH);
        assertReverse(STRING_DULIOE_DULIOE);
        assertReverse(STRING_FAITH_HOPE_LOVE);
        assertReverse(STRING_NAIVE);
        assertReverse(STRING_OO);
        assertReverse(STRING_ASCII_CODE_POINTS);
        assertReverse(STRING_ALL_CODE_POINTS);

        INVALID_SEQUENCES.forEach(TestSliceUtf8::assertReverseWithInvalidSequence);
    }

    private static void assertReverse(String string)
    {
        Slice actualReverse = reverse(utf8Slice(string));

        int[] codePoints = string.codePoints().toArray();
        codePoints = Ints.toArray(Lists.reverse(Ints.asList(codePoints)));
        Slice expectedReverse = wrappedBuffer(new String(codePoints, 0, codePoints.length).getBytes(UTF_8));

        assertThat(actualReverse).isEqualTo(expectedReverse);
    }

    private static void assertReverseWithInvalidSequence(byte[] invalidSequence)
    {
        assertThat(reverse(wrappedBuffer(invalidSequence)))
                .isEqualTo(wrappedBuffer(invalidSequence));
        assertThat(reverse(wrappedBuffer(concat(new byte[] {'a', 'b', 'c'}, invalidSequence))))
                .isEqualTo(wrappedBuffer(concat(invalidSequence, new byte[] {'c', 'b', 'a'})));
        assertThat(reverse(wrappedBuffer(concat(invalidSequence, new byte[] {'x', 'y', 'z'}))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'z', 'y', 'x'}, invalidSequence)));
        assertThat(reverse(wrappedBuffer(concat(new byte[] {'a', 'b', 'c'}, invalidSequence, new byte[] {'x', 'y', 'z'}))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'z', 'y', 'x'}, invalidSequence, new byte[] {'c', 'b', 'a'})));
    }

    @Test
    public void testCompareUtf16BE()
    {
        testCompareUtf16BESequence(STRING_HELLO);
        testCompareUtf16BESequence(STRING_OESTERREICH);
        testCompareUtf16BESequence(STRING_DULIOE_DULIOE);
        testCompareUtf16BESequence(STRING_FAITH_HOPE_LOVE);
        testCompareUtf16BESequence(STRING_NAIVE);
        testCompareUtf16BESequence(STRING_OO);
    }

    private static void testCompareUtf16BESequence(String prefix)
    {
        for (String leftSuffix : ImmutableList.of("", "a", "\uD801\uDC2D")) {
            for (String rightSuffix : ImmutableList.of("", "a", "\uD801\uDC2D")) {
                for (int leftCodePoint : UTF_16_BOUNDARY_CODE_POINTS) {
                    String leftString = prefix + new String(Character.toChars(leftCodePoint)) + leftSuffix;
                    Slice leftSlice = utf8Slice(leftString);

                    // try the UTF-16 code points at the boundaries
                    for (int rightCodePoint : UTF_16_BOUNDARY_CODE_POINTS) {
                        String rightString = prefix + new String(Character.toChars(rightCodePoint)) + rightSuffix;
                        Slice rightSlice = utf8Slice(rightString);

                        int expected = signum(leftString.compareTo(rightString));

                        int actual = compareUtf16BE(leftSlice, rightSlice);
                        assertThat(actual)
                                .withFailMessage("left: 0x%x right: 0x%x", leftCodePoint, rightCodePoint)
                                .isEqualTo(expected);
                        actual = compareUtf16BE(rightSlice, leftSlice);
                        assertThat(actual)
                                .withFailMessage("left: 0x%x right: 0x%x", leftCodePoint, rightCodePoint)
                                .isEqualTo(-expected);
                    }
                }
            }
        }
    }

    @Test
    public void testCompareUtf16BEIllegalSequences()
    {
        for (byte[] invalidSequence : INVALID_SEQUENCES) {
            Slice leftSlice = new Slice(concat(new byte[] {'F', 'O', 'O'}, invalidSequence));
            Slice rightSlice = new Slice(new byte[] {'F', 'O', 'O', 'B', 'a', 'r'});
            assertThatThrownBy(() -> compareUtf16BE(leftSlice, rightSlice))
                    .isInstanceOf(InvalidUtf8Exception.class);
            assertThatThrownBy(() -> compareUtf16BE(rightSlice, leftSlice))
                    .isInstanceOf(InvalidUtf8Exception.class);
        }
    }

    @Test
    public void testCompareUtf16BEIllegalSequenceInCommonPrefix()
    {
        byte[] prefix = "0123456789abcdef".getBytes(UTF_8);
        for (byte[] invalidSequence : INVALID_SEQUENCES) {
            Slice leftSlice = new Slice(concat(prefix, invalidSequence, new byte[] {'a'}));
            Slice rightSlice = new Slice(concat(prefix, invalidSequence, new byte[] {'b'}));
            assertThatThrownBy(() -> compareUtf16BE(leftSlice, rightSlice))
                    .isInstanceOf(InvalidUtf8Exception.class);
            assertThatThrownBy(() -> compareUtf16BE(rightSlice, leftSlice))
                    .isInstanceOf(InvalidUtf8Exception.class);
        }
    }

    @Test
    public void testCompareUtf16BECodePoint()
    {
        for (int leftCodePoint : UTF_16_TESTING_CODE_POINTS) {
            String leftString = new String(Character.toChars(leftCodePoint));

            // try the UTF-16 code points at the boundaries
            for (int rightCodePoint : UTF_16_TESTING_CODE_POINTS) {
                String rightString = new String(Character.toChars(rightCodePoint));
                int expected = signum(leftString.compareTo(rightString));

                int actual = compareUtf16BE(leftCodePoint, rightCodePoint);
                assertThat(actual)
                        .withFailMessage("left: 0x%x right: 0x%x", leftCodePoint, rightCodePoint)
                        .isEqualTo(expected);
                actual = compareUtf16BE(rightCodePoint, leftCodePoint);
                assertThat(actual)
                        .withFailMessage("left: 0x%x right: 0x%x", leftCodePoint, rightCodePoint)
                        .isEqualTo(-expected);
            }
        }
    }

    @Test
    public void testIsAscii()
    {
        assertThat(isAscii(utf8Slice(STRING_HELLO))).isTrue();
        assertThat(isAscii(utf8Slice(STRING_QUADRATICALLY))).isTrue();
        assertThat(isAscii(utf8Slice(STRING_OESTERREICH))).isFalse();
        assertThat(isAscii(utf8Slice(STRING_DULIOE_DULIOE))).isFalse();
        assertThat(isAscii(utf8Slice(STRING_FAITH_HOPE_LOVE))).isFalse();
        assertThat(isAscii(utf8Slice(STRING_NAIVE))).isFalse();
        assertThat(isAscii(utf8Slice(STRING_OO))).isFalse();
        assertThat(isAscii(utf8Slice(STRING_ASCII_CODE_POINTS))).isTrue();
        assertThat(isAscii(utf8Slice(STRING_ALL_CODE_POINTS))).isFalse();
    }

    @Test
    public void testTryGetCodePointAtMatchesStrictDecoder()
    {
        int[] interesting = {0x00, 0x41, 0x7F, 0x80, 0x9F, 0xA0, 0xBF, 0xC0, 0xC1, 0xC2, 0xDF, 0xE0, 0xE1, 0xED, 0xEF, 0xF0, 0xF1, 0xF4, 0xF5, 0xF8, 0xFF};
        Random random = new Random(7);
        int offset = 3;
        for (int iteration = 0; iteration < 50_000; iteration++) {
            int length = 1 + random.nextInt(8);
            byte[] padded = new byte[offset + length + 2];
            for (int i = 0; i < padded.length; i++) {
                padded[i] = (byte) (random.nextInt(4) == 0 ? random.nextInt(256) : interesting[random.nextInt(interesting.length)]);
            }
            for (int position = 0; position < length; position++) {
                int expected = strictCodePointAt(padded, offset + position, length - position);
                int actual = tryGetCodePointAt(padded, offset, length, position);
                String message = "bytes=%s position=%d".formatted(HexFormat.ofDelimiter(" ").formatHex(padded, offset, offset + length), position);
                if (expected >= 0) {
                    assertThat(actual).as(message).isEqualTo(expected);
                }
                else {
                    assertThat(actual).as(message).isNegative();
                }
            }
        }
    }

    @Test
    public void testTryGetCodePointAtTopOfRange()
    {
        // followed by more bytes, so that the sequences take the 32 bit path
        byte[] maxCodePoint = {(byte) 0xF4, (byte) 0x8F, (byte) 0xBF, (byte) 0xBF, 'a', 'b', 'c', 'd'};
        assertThat(tryGetCodePointAt(maxCodePoint, 0, maxCodePoint.length, 0)).isEqualTo(0x10_FFFF);
        byte[] aboveRange = {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80, 'a', 'b', 'c', 'd'};
        assertThat(tryGetCodePointAt(aboveRange, 0, aboveRange.length, 0)).isEqualTo(-4);
    }

    @Test
    public void testLengthOfCodePointSafeMatchesReference()
    {
        int[] interesting = {0x00, 0x41, 0x7F, 0x80, 0x9F, 0xBF, 0xC0, 0xC2, 0xDF, 0xE0, 0xED, 0xEF, 0xF0, 0xF4, 0xF7, 0xF8, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF};
        Random random = new Random(13);
        int offset = 2;
        for (int iteration = 0; iteration < 50_000; iteration++) {
            int length = 1 + random.nextInt(8);
            byte[] padded = new byte[offset + length + 3];
            for (int i = 0; i < padded.length; i++) {
                padded[i] = (byte) (random.nextInt(4) == 0 ? random.nextInt(256) : interesting[random.nextInt(interesting.length)]);
            }
            for (int position = 0; position < length; position++) {
                assertThat(lengthOfCodePointSafe(padded, offset, length, position))
                        .isEqualTo(referenceLengthOfCodePointSafe(padded, offset + position, length - position));
            }
        }
    }

    // The length announced by the start byte if all its continuation bytes are present, otherwise the
    // number of bytes up to the first byte that does not belong; illegal start bytes skip 1
    private static int referenceLengthOfCodePointSafe(byte[] bytes, int start, int available)
    {
        int startByte = bytes[start] & 0xFF;
        int announced = startByte < 0x80 ? 1 : startByte < 0xC0 ? -1 : startByte < 0xE0 ? 2 : startByte < 0xF0 ? 3 : startByte < 0xF8 ? 4 : startByte < 0xFC ? 5 : startByte < 0xFE ? 6 : -1;
        if (announced < 0) {
            return 1;
        }
        for (int i = 1; i < announced; i++) {
            if (i >= available || (bytes[start + i] & 0xC0) != 0x80) {
                return i;
            }
        }
        return announced;
    }

    private static int strictCodePointAt(byte[] bytes, int start, int available)
    {
        for (int length = 1; length <= Math.min(4, available); length++) {
            try {
                String string = UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, start, length)).toString();
                if (string.codePointCount(0, string.length()) == 1) {
                    return string.codePointAt(0);
                }
            }
            catch (CharacterCodingException ignored) {
                // try a longer sequence
            }
        }
        return -1;
    }

    @Test
    public void testIsAsciiBoundaries()
    {
        int[] offsets = {0, 1, 7, 8, 15, 16, 31, 63};
        int maxLength = 600;
        byte[] buffer = new byte[maxLength + 128];

        for (int offset : offsets) {
            for (int length = 0; length <= maxLength; length++) {
                // Fill guard bytes outside [offset, offset + length) with non-ASCII 0x80
                Arrays.fill(buffer, (byte) 0x80);
                for (int i = 0; i < length; i++) {
                    buffer[offset + i] = (byte) (i & 0x7F);
                }

                assertThat(isAscii(buffer, offset, length))
                        .as("offset=%d length=%d", offset, length)
                        .isTrue();
                assertThat(isAscii(wrappedBuffer(buffer, offset, length)))
                        .as("offset=%d length=%d", offset, length)
                        .isTrue();
                if (length >= Long.BYTES) {
                    assertThat(isAsciiSwar(buffer, offset, offset + length))
                            .as("swar offset=%d length=%d", offset, length)
                            .isTrue();
                }

                // Place a single non-ASCII byte at every position
                for (int badPos = 0; badPos < length; badPos++) {
                    byte saved = buffer[offset + badPos];
                    buffer[offset + badPos] = (byte) 0x80;
                    assertThat(isAscii(buffer, offset, length))
                            .as("offset=%d length=%d badPos=%d", offset, length, badPos)
                            .isFalse();
                    if (length >= Long.BYTES) {
                        assertThat(isAsciiSwar(buffer, offset, offset + length))
                                .as("swar offset=%d length=%d badPos=%d", offset, length, badPos)
                                .isFalse();
                    }
                    buffer[offset + badPos] = saved;
                }
            }
        }
    }

    @Test
    public void testIsAsciiWithoutVectorModule(@TempDir Path tempDir)
            throws Exception
    {
        List<String> command = List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xms16m",
                "-Xmx128m",
                "-cp",
                System.getProperty("java.class.path"),
                IsAsciiWithoutVectorProbe.class.getName());

        Path outputFile = Files.createTempFile(tempDir, "is-ascii-no-vector", ".log");
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(outputFile.toFile())
                .start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("Child JVM timed out\n" + Files.readString(outputFile));
        }
        assertThat(process.exitValue())
                .as("child JVM output:%n%s", Files.readString(outputFile))
                .isZero();
    }

    public static final class IsAsciiWithoutVectorProbe
    {
        private IsAsciiWithoutVectorProbe() {}

        public static void main(String[] args)
        {
            if (ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent()) {
                throw new AssertionError("Expected jdk.incubator.vector to be absent");
            }

            int[] offsets = {0, 1, 7, 8, 15, 16};
            int[] lengths = IntStream.concat(
                    IntStream.rangeClosed(0, 96),
                    IntStream.of(127, 128, 129, 255, 256, 257, 600))
                    .toArray();
            byte[] buffer = new byte[600 + 64];

            for (int offset : offsets) {
                for (int length : lengths) {
                    Arrays.fill(buffer, (byte) 0x80);
                    for (int i = 0; i < length; i++) {
                        buffer[offset + i] = (byte) (i & 0x7F);
                    }
                    if (!isAscii(buffer, offset, length)) {
                        throw new AssertionError("Expected true for array offset=%d length=%d".formatted(offset, length));
                    }
                    Slice slice = wrappedBuffer(buffer, offset, length);
                    if (!isAscii(slice)) {
                        throw new AssertionError("Expected true for slice offset=%d length=%d".formatted(offset, length));
                    }
                    for (int badPos = 0; badPos < length; badPos++) {
                        byte saved = buffer[offset + badPos];
                        buffer[offset + badPos] = (byte) 0x80;
                        if (isAscii(buffer, offset, length)) {
                            throw new AssertionError("Expected false for array offset=%d length=%d badPos=%d".formatted(offset, length, badPos));
                        }
                        if (isAscii(slice)) {
                            throw new AssertionError("Expected false for slice offset=%d length=%d badPos=%d".formatted(offset, length, badPos));
                        }
                        buffer[offset + badPos] = saved;
                    }
                }
            }

            // Verify ASCII fast paths that delegate to isAscii work without jdk.incubator.vector
            Slice ascii = utf8Slice("a".repeat(128));
            if (!reverse(ascii).equals(ascii)) {
                throw new AssertionError("reverse failed on ASCII slice without vector module");
            }
            if (!fixInvalidUtf8(ascii).equals(ascii)) {
                throw new AssertionError("fixInvalidUtf8 failed on ASCII slice without vector module");
            }
            if (toCodePoints(ascii).length != 128) {
                throw new AssertionError("toCodePoints failed on ASCII slice without vector module");
            }
            if (codePointByteLengths(ascii).length != 128) {
                throw new AssertionError("codePointByteLengths failed on ASCII slice without vector module");
            }

            // Verify toUpperCase and toLowerCase SWAR fallback paths work without jdk.incubator.vector
            Slice upperAscii = utf8Slice("A".repeat(128));
            if (!toUpperCase(ascii).equals(upperAscii)) {
                throw new AssertionError("toUpperCase failed on lowercase ASCII slice without vector module");
            }
            if (!toUpperCase(upperAscii).equals(upperAscii)) {
                throw new AssertionError("toUpperCase failed on uppercase ASCII slice without vector module");
            }
            if (!toLowerCase(upperAscii).equals(ascii)) {
                throw new AssertionError("toLowerCase failed on uppercase ASCII slice without vector module");
            }
            if (!toLowerCase(ascii).equals(ascii)) {
                throw new AssertionError("toLowerCase failed on lowercase ASCII slice without vector module");
            }
            Slice lateChangeUpper = utf8Slice("A".repeat(70) + "z" + "A".repeat(50));
            if (!toUpperCase(lateChangeUpper).equals(utf8Slice("A".repeat(70) + "Z" + "A".repeat(50)))) {
                throw new AssertionError("toUpperCase failed on late change without vector module");
            }
            Slice lateChangeLower = utf8Slice("a".repeat(70) + "Z" + "a".repeat(50));
            if (!toLowerCase(lateChangeLower).equals(utf8Slice("a".repeat(70) + "z" + "a".repeat(50)))) {
                throw new AssertionError("toLowerCase failed on late change without vector module");
            }
            Slice mixedCase = utf8Slice("A".repeat(40) + "öÉ" + "a".repeat(40));
            if (!toUpperCase(mixedCase).equals(utf8Slice("A".repeat(40) + "ÖÉ" + "A".repeat(40)))) {
                throw new AssertionError("toUpperCase failed on mixed slice without vector module");
            }
            if (!toLowerCase(mixedCase).equals(utf8Slice("a".repeat(40) + "öé" + "a".repeat(40)))) {
                throw new AssertionError("toLowerCase failed on mixed slice without vector module");
            }

            // Verify the UTF-8 validation of fixInvalidUtf8 and compareUtf16BE falls back to SWAR on valid non-ASCII input
            Slice nonAscii = utf8Slice("é".repeat(40) + "😀".repeat(8));
            if (!fixInvalidUtf8(nonAscii).equals(nonAscii)) {
                throw new AssertionError("fixInvalidUtf8 failed on non-ASCII slice without vector module");
            }
            Slice nonAsciiOther = utf8Slice("é".repeat(40) + "😁".repeat(8));
            if (compareUtf16BE(nonAscii, nonAsciiOther) >= 0 || compareUtf16BE(nonAsciiOther, nonAscii) <= 0 || compareUtf16BE(nonAscii, nonAscii) != 0) {
                throw new AssertionError("compareUtf16BE failed on non-ASCII slices without vector module");
            }

            // Verify countCodePoints and offsetOfCodePoint fall back to SWAR without loading Utf8Vector
            Slice multibyte = utf8Slice("a".repeat(64) + "é".repeat(40) + "😀".repeat(32));
            if (countCodePoints(ascii) != 128) {
                throw new AssertionError("countCodePoints failed on ASCII slice without vector module");
            }
            if (countCodePoints(multibyte) != 136) {
                throw new AssertionError("countCodePoints failed on multibyte slice without vector module");
            }
            if (offsetOfCodePoint(multibyte, 64, 40) != 144) {
                throw new AssertionError("offsetOfCodePoint failed on multibyte slice without vector module");
            }
            if (offsetOfCodePoint(multibyte, 135) != multibyte.length() - 4) {
                throw new AssertionError("offsetOfCodePoint end failed without vector module");
            }
        }
    }

    @Test
    public void testCaseConversionGrowingMappingBeforeAsciiRun()
    {
        // these mappings take more bytes than their input, so the output has to grow before the ASCII run
        String upper = "ɐ".repeat(8) + "abcdefghijklmnop";
        assertThat(toUpperCase(utf8Slice(upper))).isEqualTo(utf8Slice(upper.toUpperCase(Locale.ROOT)));
        String lower = "Ⱥ".repeat(8) + "ABCDEFGHIJKLMNOP";
        assertThat(toLowerCase(utf8Slice(lower))).isEqualTo(utf8Slice(lower.toLowerCase(Locale.ROOT)));
    }

    @Test
    public void testAsciiCaseVectorBoundaries()
    {
        int[] lengths = {0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 128, 129, 256, 260};
        String nonAscii = "öÉß";

        for (int length : lengths) {
            StringBuilder allAscii = new StringBuilder(length);
            for (int i = 0; i < length; i++) {
                allAscii.append((char) (i & 0x7F));
            }
            assertCaseChangeWithGuards(allAscii.toString());

            // All-uppercase input with a single planted lowercase 'z' exercises the upper-case scan at every boundary
            String allUpper = "A".repeat(length);
            assertCaseChangeWithGuards(allUpper);
            // All-lowercase input with a single planted uppercase 'Z' mirrors it for the lower-case scan
            String allLower = "z".repeat(length);
            assertCaseChangeWithGuards(allLower);

            for (int pos : new int[] {0, 1, 7, 8, 15, 16, 31, 32, 63, 64, length / 2, length - 1}) {
                if (pos < 0 || pos >= length) {
                    continue;
                }
                assertCaseChangeWithGuards("A".repeat(pos) + "z" + "A".repeat(length - pos - 1));
                assertCaseChangeWithGuards("z".repeat(pos) + "Z" + "z".repeat(length - pos - 1));
            }

            if (length >= 10) {
                for (int pos : new int[] {0, 8, 16, 32, 64, length - nonAscii.length()}) {
                    if (pos < 0 || pos + nonAscii.length() > length) {
                        continue;
                    }
                    assertCaseChangeWithGuards("a".repeat(pos) + nonAscii + "a".repeat(length - pos - nonAscii.length()));
                    assertCaseChangeWithGuards("A".repeat(pos) + nonAscii + "A".repeat(length - pos - nonAscii.length()));
                }
            }
        }
    }

    private static void assertCaseChangeWithGuards(String string)
    {
        assertCaseChange(string);
        assertCaseChangeAtOffset(string);
    }

    @Test
    public void testCountAndOffsetCodePointsVectorBoundaries()
    {
        int[] offsets = {0, 1, 7, 15, 31};
        int[] targetLengths = {0, 1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 128, 255, 256, 257, 300};
        String[] alphabetNames = {"ascii", "latin", "cjk", "emoji", "mixed"};
        int[][] alphabets = {
                {'a', 'b', 'Z', '0'},
                {'a', 0xE9, 'b', 0x00DF},
                {0x4E2D, 0x6587, 0x6F22},
                {0x1F600, 0x1F680, 0x1F30D},
                {'a', 0xE9, 0x4E2D, 0x1F600},
        };

        for (int alphabetIndex = 0; alphabetIndex < alphabets.length; alphabetIndex++) {
            String alphabetName = alphabetNames[alphabetIndex];
            int[] alphabet = alphabets[alphabetIndex];
            for (int targetLength : targetLengths) {
                StringBuilder builder = new StringBuilder();
                int idx = 0;
                int bytesLength = 0;
                while (true) {
                    int codePoint = alphabet[idx++ % alphabet.length];
                    int cpLength = lengthOfCodePoint(codePoint);
                    if (bytesLength + cpLength > targetLength) {
                        break;
                    }
                    builder.appendCodePoint(codePoint);
                    bytesLength += cpLength;
                }
                while (bytesLength < targetLength) {
                    builder.append('a');
                    bytesLength++;
                }
                byte[] utf8 = builder.toString().getBytes(UTF_8);
                int expectedCodePoints = builder.codePointCount(0, builder.length());

                for (int offset : offsets) {
                    byte[] buffer = new byte[offset + utf8.length + 32];
                    // Fill guard bytes outside the slice range with continuation bytes (0x80)
                    Arrays.fill(buffer, (byte) 0x80);
                    System.arraycopy(utf8, 0, buffer, offset, utf8.length);

                    assertThat(countCodePoints(buffer, offset, utf8.length))
                            .as("alphabet=%s length=%d offset=%d", alphabetName, utf8.length, offset)
                            .isEqualTo(expectedCodePoints);

                    int pos = 0;
                    for (int cp = 0; cp < expectedCodePoints; cp++) {
                        assertThat(offsetOfCodePoint(buffer, offset, utf8.length, cp))
                                .as("alphabet=%s length=%d offset=%d cp=%d", alphabetName, utf8.length, offset, cp)
                                .isEqualTo(pos);
                        pos += lengthOfCodePoint(buffer, offset, utf8.length, pos);
                    }
                    assertThat(offsetOfCodePoint(buffer, offset, utf8.length, expectedCodePoints))
                            .as("alphabet=%s length=%d offset=%d end", alphabetName, utf8.length, offset)
                            .isEqualTo(-1);
                }
            }
        }

        // Sweep a single multibyte character across an unrolled vector block to verify the ASCII skip checks every vector
        for (int pos = 0; pos <= 300; pos++) {
            Slice slice = utf8Slice("a".repeat(pos) + "é" + "a".repeat(512 - pos));
            assertThat(countCodePoints(slice))
                    .as("single multibyte at pos=%d", pos)
                    .isEqualTo(513);
            assertThat(offsetOfCodePoint(slice, pos))
                    .as("offset at multibyte pos=%d", pos)
                    .isEqualTo(pos);
            assertThat(offsetOfCodePoint(slice, pos + 1))
                    .as("offset after multibyte pos=%d", pos)
                    .isEqualTo(pos + 2);
        }

        // Pin compatibility with scalar behavior on long malformed input (0xC0 is not a continuation byte)
        byte[] malformed = new byte[65];
        Arrays.fill(malformed, (byte) 0xC0);
        Slice malformedSlice = wrappedBuffer(malformed);
        assertThat(countCodePoints(malformedSlice)).isEqualTo(65);
        assertThat(offsetOfCodePoint(malformedSlice, 16)).isEqualTo(16);

        // Non-zero scan start on mixed-width text with count >= 16
        assertThat(offsetOfCodePoint(utf8Slice("a".repeat(64) + "😀".repeat(32)), 64, 20)).isEqualTo(144);
    }

    @Test
    public void testIsUtf8()
    {
        for (String string : List.of(
                STRING_EMPTY,
                STRING_HELLO,
                STRING_QUADRATICALLY,
                STRING_OESTERREICH,
                STRING_DULIOE_DULIOE,
                STRING_FAITH_HOPE_LOVE,
                STRING_NAIVE,
                STRING_OO,
                STRING_ASCII_CODE_POINTS,
                STRING_ALL_CODE_POINTS,
                STRING_ALL_CODE_POINTS_RANDOM)) {
            assertThat(isUtf8(utf8Slice(string))).isTrue();
        }
    }

    @Test
    public void testIsUtf8VectorFastPathBoundaries()
    {
        int[] offsets = {0, 1, 7, 15, 31};
        int[] targetLengths = {0, 1, 2, 4, 7, 8, 9, 12, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 128, 256, 300};
        String[] alphabetNames = {"ascii", "latin", "cjk", "emoji", "mixed"};
        int[][] alphabets = {
                {'a', 'b', 'Z', '0'},
                {'a', 0xE9, 'b', 0x00DF},
                {0x4E2D, 0x6587, 0x6F22},
                {0x1F600, 0x1F680, 0x1F30D},
                {'a', 0xE9, 0x4E2D, 0x1F600},
        };

        for (int alphabetIndex = 0; alphabetIndex < alphabets.length; alphabetIndex++) {
            String alphabetName = alphabetNames[alphabetIndex];
            int[] alphabet = alphabets[alphabetIndex];
            for (int targetLength : targetLengths) {
                StringBuilder builder = new StringBuilder();
                int idx = 0;
                int bytesLength = 0;
                while (true) {
                    int codePoint = alphabet[idx++ % alphabet.length];
                    int cpLength = lengthOfCodePoint(codePoint);
                    if (bytesLength + cpLength > targetLength) {
                        break;
                    }
                    builder.appendCodePoint(codePoint);
                    bytesLength += cpLength;
                }
                // Pad the start with ASCII to hit targetLength exactly while keeping any trailing multibyte sequence intact
                byte[] utf8 = ("a".repeat(targetLength - bytesLength) + builder).getBytes(UTF_8);

                for (int offset : offsets) {
                    byte[] buffer = new byte[offset + utf8.length + 32];
                    // Fill guard bytes outside the slice range with invalid 0xFF
                    Arrays.fill(buffer, INVALID_FF_BYTE);
                    System.arraycopy(utf8, 0, buffer, offset, utf8.length);

                    assertThat(isUtf8(wrappedBuffer(buffer, offset, utf8.length)))
                            .as("alphabet=%s length=%d offset=%d", alphabetName, utf8.length, offset)
                            .isTrue();

                    for (int badPos : new int[] {0, 1, 7, 8, 15, 16, 31, 32, 63, 64, utf8.length - 1}) {
                        if (badPos < 0 || badPos >= utf8.length) {
                            continue;
                        }
                        byte saved = buffer[offset + badPos];
                        buffer[offset + badPos] = INVALID_FF_BYTE;
                        assertThat(isUtf8(wrappedBuffer(buffer, offset, utf8.length)))
                                .as("alphabet=%s length=%d offset=%d badPos=%d byte=0xFF", alphabetName, utf8.length, offset, badPos)
                                .isFalse();
                        buffer[offset + badPos] = (byte) 0xC0;
                        assertThat(isUtf8(wrappedBuffer(buffer, offset, utf8.length)))
                                .as("alphabet=%s length=%d offset=%d badPos=%d byte=0xC0", alphabetName, utf8.length, offset, badPos)
                                .isFalse();
                        buffer[offset + badPos] = saved;
                    }

                    if (utf8.length > 1 && (utf8[utf8.length - 1] & 0xC0) == 0x80) {
                        assertThat(isUtf8(wrappedBuffer(buffer, offset, utf8.length - 1)))
                                .as("alphabet=%s length=%d offset=%d truncated", alphabetName, utf8.length, offset)
                                .isFalse();
                    }
                }
            }
        }
    }

    @Test
    public void testIsUtf8Boundaries()
    {
        for (int codePoint : new int[] {0, 0x7F, 0x80, 0x7FF, 0x800, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x10FFFF}) {
            byte[] sequence = new String(Character.toChars(codePoint)).getBytes(UTF_8);
            assertUtf8AtOffsets(sequence, true);
            for (int length = 1; length < sequence.length; length++) {
                assertUtf8AtOffsets(Arrays.copyOf(sequence, length), false);
            }
            for (int continuation = 1; continuation < sequence.length; continuation++) {
                byte[] invalid = sequence.clone();
                invalid[continuation] = X_CHAR;
                assertUtf8AtOffsets(invalid, false);
            }
        }
        for (byte[] sequence : INVALID_SEQUENCES) {
            assertUtf8AtOffsets(sequence, false);
        }
        assertUtf8AtOffsets(new byte[] {INVALID_FE_BYTE}, false);
        assertUtf8AtOffsets(new byte[] {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80}, false);
    }

    private static void assertUtf8AtOffsets(byte[] sequence, boolean valid)
    {
        for (int prefixLength = 0; prefixLength <= 16; prefixLength++) {
            for (int suffixLength = 0; suffixLength <= 16; suffixLength++) {
                // Invalid bytes outside the slice must not affect validation.
                byte[] bytes = new byte[1 + prefixLength + sequence.length + suffixLength + 1];
                Arrays.fill(bytes, X_CHAR);
                bytes[0] = INVALID_FF_BYTE;
                bytes[bytes.length - 1] = INVALID_FF_BYTE;
                System.arraycopy(sequence, 0, bytes, 1 + prefixLength, sequence.length);
                assertThat(isUtf8(wrappedBuffer(bytes, 1, bytes.length - 2))).isEqualTo(valid);
            }
        }
    }

    @Test
    public void testIsUtf8AgainstDecoder()
    {
        CharsetDecoder decoder = UTF_8.newDecoder();
        for (int first = 0; first < 256; first++) {
            assertUtf8MatchesDecoder(decoder, new byte[] {(byte) first});
            for (int second = 0; second < 256; second++) {
                assertUtf8MatchesDecoder(decoder, new byte[] {(byte) first, (byte) second});
            }
        }

        Random random = new Random(0);
        for (int iteration = 0; iteration < 10_000; iteration++) {
            byte[] bytes = new byte[random.nextInt(65)];
            random.nextBytes(bytes);
            assertUtf8MatchesDecoder(decoder, bytes);

            int[] codePoints = random.ints(random.nextInt(32) + 1, 0, ALL_CODE_POINTS.length)
                    .map(index -> ALL_CODE_POINTS[index])
                    .toArray();
            byte[] utf8 = new String(codePoints, 0, codePoints.length).getBytes(UTF_8);
            assertUtf8MatchesDecoder(decoder, utf8);
            utf8[random.nextInt(utf8.length)] = (byte) random.nextInt(256);
            assertUtf8MatchesDecoder(decoder, utf8);
        }
    }

    @Test
    public void testIsUtf8InvalidSequenceInsideLongAscii()
    {
        // Long ASCII runs are skipped several vectors at a time, so an invalid sequence must be
        // detected wherever it lands: in the first block, inside a skipped run, just after one,
        // or in the trailing bytes.
        byte[] ascii = new byte[1000];
        Arrays.fill(ascii, X_CHAR);
        assertThat(isUtf8(wrappedBuffer(ascii))).isTrue();

        byte[] loneContinuation = {CONTINUATION_BYTE};
        byte[] truncatedThreeByteSequence = {(byte) 0xE2, (byte) 0x82};
        byte[] truncatedFourByteSequence = {(byte) 0xF0, (byte) 0x9F, (byte) 0x98};
        byte[] overlongTwoByteSequence = {(byte) 0xC0, (byte) 0x80};
        byte[] overlongThreeByteSequence = {(byte) 0xE0, (byte) 0x80, (byte) 0x80};
        byte[] validThreeByteSequence = "\u20AC".getBytes(UTF_8);

        for (int offset = 0; offset < ascii.length; offset++) {
            assertUtf8PlantedAt(ascii, loneContinuation, offset, false);
            assertUtf8PlantedAt(ascii, truncatedThreeByteSequence, offset, false);
            assertUtf8PlantedAt(ascii, truncatedFourByteSequence, offset, false);
            assertUtf8PlantedAt(ascii, overlongTwoByteSequence, offset, false);
            assertUtf8PlantedAt(ascii, overlongThreeByteSequence, offset, false);
            assertUtf8PlantedAt(ascii, validThreeByteSequence, offset, true);
        }
    }

    private static void assertUtf8PlantedAt(byte[] ascii, byte[] sequence, int offset, boolean valid)
    {
        if (offset + sequence.length > ascii.length) {
            return;
        }
        byte[] bytes = ascii.clone();
        System.arraycopy(sequence, 0, bytes, offset, sequence.length);
        if (isUtf8(wrappedBuffer(bytes)) != valid) {
            fail("isUtf8 %s %s sequence %s at offset %d of %d ASCII bytes",
                    valid ? "rejected" : "accepted",
                    valid ? "valid" : "invalid",
                    Arrays.toString(sequence),
                    offset,
                    ascii.length);
        }
    }

    private static void assertUtf8MatchesDecoder(CharsetDecoder decoder, byte[] bytes)
    {
        try {
            decoder.decode(ByteBuffer.wrap(bytes));
            if (!isUtf8(wrappedBuffer(bytes))) {
                fail("isUtf8 rejected valid UTF-8: %s", Arrays.toString(bytes));
            }
        }
        catch (CharacterCodingException e) {
            if (isUtf8(wrappedBuffer(bytes))) {
                fail("isUtf8 accepted invalid UTF-8: %s", Arrays.toString(bytes));
            }
        }
    }

    @Test
    public void testFixInvalidUtf8()
    {
        assertFixInvalidUtf8(utf8Slice(STRING_OESTERREICH), utf8Slice(STRING_OESTERREICH));
        assertFixInvalidUtf8(utf8Slice(STRING_HELLO), utf8Slice(STRING_HELLO));
        assertFixInvalidUtf8(utf8Slice(STRING_QUADRATICALLY), utf8Slice(STRING_QUADRATICALLY));
        assertFixInvalidUtf8(utf8Slice(STRING_OESTERREICH), utf8Slice(STRING_OESTERREICH));
        assertFixInvalidUtf8(utf8Slice(STRING_DULIOE_DULIOE), utf8Slice(STRING_DULIOE_DULIOE));
        assertFixInvalidUtf8(utf8Slice(STRING_FAITH_HOPE_LOVE), utf8Slice(STRING_FAITH_HOPE_LOVE));
        assertFixInvalidUtf8(utf8Slice(STRING_NAIVE), utf8Slice(STRING_NAIVE));
        assertFixInvalidUtf8(utf8Slice(STRING_OO), utf8Slice(STRING_OO));
        assertFixInvalidUtf8(utf8Slice(STRING_ASCII_CODE_POINTS), utf8Slice(STRING_ASCII_CODE_POINTS));
        assertFixInvalidUtf8(utf8Slice(STRING_ALL_CODE_POINTS), utf8Slice(STRING_ALL_CODE_POINTS));

        // max valid value for 2, 3, and 4 byte sequences
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_2_BYTE, CONTINUATION_BYTE), utf8Slice("X\u07FF"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_3_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFF"));
        // 4 byte sequence is limited to U+10FFFF by RFC 3629
        assertFixInvalidUtf8(
                wrappedBuffer(X_CHAR, (byte) 0xF4, (byte) 0x8F, CONTINUATION_BYTE, CONTINUATION_BYTE),
                wrappedBuffer(X_CHAR, (byte) 0xF4, (byte) 0x8F, CONTINUATION_BYTE, CONTINUATION_BYTE));

        // 4 byte sequence is limited to 10FFFF
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));

        // 5 and 6 byte sequences are always invalid
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));

        // continuation byte alone is invalid
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));

        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FE_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FF_BYTE), utf8Slice("X\uFFFD"));

        // sequences with not enough continuation bytes, but enough bytes
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_2_BYTE, X_CHAR), utf8Slice("X\uFFFDX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_3_BYTE, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_3_BYTE, CONTINUATION_BYTE, X_CHAR), utf8Slice("X\uFFFDX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR), utf8Slice("X\uFFFDX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, X_CHAR, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR), utf8Slice("X\uFFFDX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, X_CHAR, X_CHAR, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR, X_CHAR), utf8Slice("X\uFFFDXX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, X_CHAR), utf8Slice("X\uFFFDX"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FE_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FF_BYTE), utf8Slice("X\uFFFD"));

        // truncated sequences
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_2_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_3_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_3_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, START_6_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FE_BYTE), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, INVALID_FF_BYTE), utf8Slice("X\uFFFD"));
        // min and max surrogate characters
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, (byte) 0b11101101, (byte) 0xA0, (byte) 0x80), utf8Slice("X\uFFFD"));
        assertFixInvalidUtf8(wrappedBuffer(X_CHAR, (byte) 0b11101101, (byte) 0xBF, (byte) 0xBF), utf8Slice("X\uFFFD"));
    }

    private static void assertFixInvalidUtf8(Slice testSlice, Slice expectedSlice)
    {
        assertThat(fixInvalidUtf8(testSlice)).isEqualTo(expectedSlice);
    }

    @Test
    public void testCaseChange()
    {
        assertCaseChange(STRING_ALL_CODE_POINTS);
        assertCaseChange(STRING_FAITH_HOPE_LOVE);
        assertCaseChange(STRING_HELLO);
        assertCaseChange(STRING_QUADRATICALLY);
        assertCaseChange(STRING_OESTERREICH);
        assertCaseChange(STRING_DULIOE_DULIOE);
        assertCaseChange(STRING_FAITH_HOPE_LOVE);
        assertCaseChange(STRING_NAIVE);
        assertCaseChange(STRING_OO);
        assertCaseChange(STRING_ASCII_CODE_POINTS);
        // Start translation before the ASCII range and keep every byte in a full word.
        assertCaseChange("a" + STRING_ASCII_CODE_POINTS + "aaaaaaaa");
        assertCaseChange("A" + STRING_ASCII_CODE_POINTS + "AAAAAAAA");
        // A multibyte character at each position of a word, after ASCII words that change in both
        // directions, so the conversion falls back mid-word with part of the output already written.
        for (String prefix : new String[] {"", "aAaAaAaA", "aAaAaAaAAaAaAaAa"}) {
            for (String letter : new String[] {"a", "A"}) {
                for (int position = 0; position < Long.BYTES; position++) {
                    for (String multibyte : new String[] {"\u00E9", "\u20AC", "\uD83D\uDE00"}) {
                        String string = prefix + letter.repeat(position) + multibyte + "bCdEfGhIjK";
                        assertCaseChange(string);
                        assertCaseChangeAtOffset(string);
                    }
                }
            }
        }
        assertCaseChange(STRING_ALL_CODE_POINTS);
        assertCaseChange(STRING_ALL_CODE_POINTS_RANDOM);

        toLowerCase(Slices.wrappedBuffer(INVALID_SEQUENCE_TO_LOWER_EXPANDS));

        INVALID_SEQUENCES.forEach(TestSliceUtf8::assertCaseChangeWithInvalidSequence);
    }

    @Test
    public void testToUpperCaseNoOpWrapsInputRange()
    {
        byte[] bytes = "HELLO".getBytes(UTF_8);

        Slice upper = toUpperCase(bytes, 0, bytes.length);
        bytes[0] = 'Y';

        assertThat(upper.toStringUtf8()).isEqualTo("YELLO");
    }

    @Test
    public void testCaseChangeNoOpWrapsInputRangeForNonAscii()
    {
        byte[] upperBytes = "Ö".getBytes(UTF_8);
        Slice upper = toUpperCase(upperBytes, 0, upperBytes.length);
        upperBytes[1] = (byte) 0x98;
        assertThat(upper.toStringUtf8()).isEqualTo("Ø");

        byte[] lowerBytes = "ö".getBytes(UTF_8);
        Slice lower = toLowerCase(lowerBytes, 0, lowerBytes.length);
        lowerBytes[1] = (byte) 0xB8;
        assertThat(lower.toStringUtf8()).isEqualTo("ø");
    }

    private static void assertCaseChangeWithInvalidSequence(byte[] invalidSequence)
    {
        assertThat(toLowerCase(wrappedBuffer(invalidSequence)))
                .isEqualTo(wrappedBuffer(invalidSequence));
        assertThat(toUpperCase(wrappedBuffer(invalidSequence)))
                .isEqualTo(wrappedBuffer(invalidSequence));
        assertThat(toTitleCase(wrappedBuffer(invalidSequence)))
                .isEqualTo(wrappedBuffer(invalidSequence));

        assertThat(toLowerCase(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'f', 'o', 'o'}, invalidSequence)));
        assertThat(toUpperCase(wrappedBuffer(concat(new byte[] {'f', 'o', 'o'}, invalidSequence))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence)));
        // an invalid sequence is copied verbatim and does not start a new word
        assertThat(toTitleCase(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'F', 'o', 'o'}, invalidSequence)));

        assertThat(toLowerCase(wrappedBuffer(concat(invalidSequence, new byte[] {'F', 'O', 'O'}))))
                .isEqualTo(wrappedBuffer(concat(invalidSequence, new byte[] {'f', 'o', 'o'})));
        assertThat(toUpperCase(wrappedBuffer(concat(invalidSequence, new byte[] {'f', 'o', 'o'}))))
                .isEqualTo(wrappedBuffer(concat(invalidSequence, new byte[] {'F', 'O', 'O'})));

        assertThat(toLowerCase(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence, new byte[] {'B', 'A', 'R'}))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'f', 'o', 'o'}, invalidSequence, new byte[] {'b', 'a', 'r'})));
        assertThat(toUpperCase(wrappedBuffer(concat(new byte[] {'f', 'o', 'o'}, invalidSequence, new byte[] {'b', 'a', 'r'}))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence, new byte[] {'B', 'A', 'R'})));

        // invalid sequence at start followed by text should not start a new word
        assertThat(toTitleCase(wrappedBuffer(concat(invalidSequence, new byte[] {'F', 'O', 'O'}))))
                .isEqualTo(wrappedBuffer(concat(invalidSequence, new byte[] {'F', 'o', 'o'})));
        // invalid sequence in middle should not start a new word
        assertThat(toTitleCase(wrappedBuffer(concat(new byte[] {'F', 'O', 'O'}, invalidSequence, new byte[] {'B', 'A', 'R'}))))
                .isEqualTo(wrappedBuffer(concat(new byte[] {'F', 'o', 'o'}, invalidSequence, new byte[] {'b', 'a', 'r'})));
    }

    // Converts a slice that starts at a nonzero offset into a larger array, whose neighbouring bytes
    // would change the result if they were read or written.
    private static void assertCaseChangeAtOffset(String string)
    {
        byte[] bytes = string.getBytes(UTF_8);
        byte[] expectedLower = lowerByCodePoint(string).getBytes(UTF_8);
        byte[] expectedUpper = upperByCodePoint(string).getBytes(UTF_8);
        for (byte guard : new byte[] {'z', 'Z'}) {
            byte[] padded = new byte[bytes.length + 8];
            Arrays.fill(padded, guard);
            System.arraycopy(bytes, 0, padded, 3, bytes.length);
            Slice slice = wrappedBuffer(padded, 3, bytes.length);

            assertThat(toLowerCase(slice)).isEqualTo(wrappedBuffer(expectedLower));
            assertThat(toUpperCase(slice)).isEqualTo(wrappedBuffer(expectedUpper));
        }
    }

    private static void assertCaseChange(String string)
    {
        String expectedLower = lowerByCodePoint(string);
        Slice actualLower = toLowerCase(utf8Slice(string));
        assertThat(actualLower).isEqualTo(wrappedBuffer(expectedLower.getBytes(UTF_8)));

        String expectedUpper = upperByCodePoint(string);
        Slice actualUpper = toUpperCase(utf8Slice(string));
        assertThat(actualUpper).isEqualTo(wrappedBuffer(expectedUpper.getBytes(UTF_8)));

        String expectedTitle = titleByCodePoint(string);
        Slice actualTitle = toTitleCase(utf8Slice(string));
        assertThat(actualTitle).isEqualTo(wrappedBuffer(expectedTitle.getBytes(UTF_8)));

        // lower the upper and upper the lower
        // NOTE: not all code points roundtrip, so calculate the expected
        assertThat(toLowerCase(actualUpper)).isEqualTo(wrappedBuffer(lowerByCodePoint(expectedUpper).getBytes(UTF_8)));
        assertThat(toUpperCase(actualLower)).isEqualTo(wrappedBuffer(upperByCodePoint(expectedLower).getBytes(UTF_8)));
    }

    @Test
    public void testTitleCase()
    {
        // first cased code point of every whitespace-delimited word is title cased, the rest lower cased
        assertThat(toTitleCase(utf8Slice("hello world")).toStringUtf8()).isEqualTo("Hello World");
        assertThat(toTitleCase(utf8Slice("HELLO WORLD")).toStringUtf8()).isEqualTo("Hello World");
        assertThat(toTitleCase(utf8Slice("hELLO wORLD")).toStringUtf8()).isEqualTo("Hello World");

        // already title cased input is returned wrapping the original range
        Slice alreadyTitle = utf8Slice("Hello World");
        assertThat(toTitleCase(alreadyTitle).toStringUtf8()).isEqualTo("Hello World");

        // empty and whitespace-only input
        assertThat(toTitleCase(EMPTY_SLICE).toStringUtf8()).isEqualTo("");
        assertThat(toTitleCase(utf8Slice("   ")).toStringUtf8()).isEqualTo("   ");

        // multiple and leading/trailing whitespace runs
        assertThat(toTitleCase(utf8Slice("  foo   bar baz  ")).toStringUtf8()).isEqualTo("  Foo   Bar Baz  ");

        // non-letter code points consume but do not break a word; whitespace resets it
        assertThat(toTitleCase(utf8Slice("apple ☃ snowman")).toStringUtf8()).isEqualTo("Apple ☃ Snowman");
        assertThat(toTitleCase(utf8Slice("123abc def")).toStringUtf8()).isEqualTo("123abc Def");

        // non-ASCII title casing
        assertThat(toTitleCase(utf8Slice("école straße")).toStringUtf8()).isEqualTo("École Straße");
    }

    @Test
    public void testToTitleCaseNoOpWrapsInputRange()
    {
        byte[] bytes = "Hello World".getBytes(UTF_8);

        Slice title = toTitleCase(bytes, 0, bytes.length);
        bytes[0] = 'Y';

        assertThat(title.toStringUtf8()).isEqualTo("Yello World");
    }

    private static String lowerByCodePoint(String string)
    {
        int[] upperCodePoints = string.codePoints().map(Character::toLowerCase).toArray();
        return new String(upperCodePoints, 0, upperCodePoints.length);
    }

    private static String upperByCodePoint(String string)
    {
        int[] upperCodePoints = string.codePoints().map(Character::toUpperCase).toArray();
        return new String(upperCodePoints, 0, upperCodePoints.length);
    }

    private static String titleByCodePoint(String string)
    {
        int[] codePoints = string.codePoints().toArray();
        boolean wordStart = true;
        for (int i = 0; i < codePoints.length; i++) {
            int codePoint = codePoints[i];
            if (Character.isWhitespace(codePoint)) {
                wordStart = true;
            }
            else {
                codePoints[i] = wordStart ? Character.toTitleCase(codePoint) : Character.toLowerCase(codePoint);
                wordStart = false;
            }
        }
        return new String(codePoints, 0, codePoints.length);
    }

    @Test
    public void testLeftTrim()
    {
        assertLeftTrim("");
        assertLeftTrim("hello");
        assertLeftTrim("hello world");
        assertLeftTrim("hello world  ");
        assertLeftTrim(EM_SPACE_SURROUNDED_BY_CONTINUATION_BYTE);
        // bytes just outside the ASCII whitespace ranges
        assertLeftTrim("!hello!");
        assertLeftTrim("\u0008hello\u001B");
        assertLeftTrim("\u000Ehello");

        INVALID_SEQUENCES.forEach(TestSliceUtf8::assertLeftTrim);
    }

    private static void assertLeftTrim(String string)
    {
        assertLeftTrim(string.getBytes(UTF_8));
    }

    private static void assertLeftTrim(byte[] sequence)
    {
        assertThat(leftTrim(wrappedBuffer(sequence))).isEqualTo(wrappedBuffer(sequence));
        assertThat(leftTrim(wrappedBuffer(sequence), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
        assertThat(leftTrim(wrappedBuffer(concat(new byte[] {'@'}, sequence)), new int[] {'@'})).isEqualTo(wrappedBuffer(sequence));
        for (int codePoint : ALL_CODE_POINTS) {
            if (Character.isWhitespace(codePoint)) {
                byte[] whitespace = new String(new int[] {codePoint}, 0, 1).getBytes(UTF_8);
                assertThat(leftTrim(wrappedBuffer(concat(whitespace, sequence)))).isEqualTo(wrappedBuffer(sequence));
                assertThat(leftTrim(wrappedBuffer(concat(whitespace, sequence)), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
                assertThat(leftTrim(wrappedBuffer(concat(whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace, sequence)), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
            }
        }
    }

    @Test
    public void testTrimLongAsciiWhitespaceRuns()
    {
        // all ten ASCII whitespace bytes: U+0009..U+000D and U+001C..U+0020
        byte[] whitespace = new byte[] {'\t', '\n', 0x0B, 0x0C, '\r', 0x1C, 0x1D, 0x1E, 0x1F, ' '};
        for (byte[] sequence : List.of("hello".getBytes(UTF_8), "!hello!".getBytes(UTF_8), "\u0008hello\u001B".getBytes(UTF_8), "\u000Ehello\u000E".getBytes(UTF_8))) {
            Slice expected = wrappedBuffer(sequence);
            Slice padded = wrappedBuffer(concat(whitespace, whitespace, sequence, whitespace, whitespace));
            assertThat(leftTrim(padded)).isEqualTo(wrappedBuffer(concat(sequence, whitespace, whitespace)));
            assertThat(rightTrim(padded)).isEqualTo(wrappedBuffer(concat(whitespace, whitespace, sequence)));
            assertThat(trim(padded)).isEqualTo(expected);
        }
    }

    @Test
    public void testRightTrim()
    {
        assertRightTrim("");
        assertRightTrim("hello");
        assertRightTrim("hello world");
        assertRightTrim("  hello world");
        assertRightTrim(EM_SPACE_SURROUNDED_BY_CONTINUATION_BYTE);
        // bytes just outside the ASCII whitespace ranges
        assertRightTrim("!hello!");
        assertRightTrim("\u0008hello\u001B");
        assertRightTrim("hello\u000E");

        INVALID_SEQUENCES.forEach(TestSliceUtf8::assertRightTrim);
    }

    private static void assertRightTrim(String string)
    {
        assertRightTrim(string.getBytes(UTF_8));
    }

    private static void assertRightTrim(byte[] sequence)
    {
        assertThat(rightTrim(wrappedBuffer(sequence))).isEqualTo(wrappedBuffer(sequence));
        assertThat(rightTrim(wrappedBuffer(sequence), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
        assertThat(rightTrim(wrappedBuffer(concat(sequence, new byte[] {'@'})), new int[] {'@'})).isEqualTo(wrappedBuffer(sequence));
        for (int codePoint : ALL_CODE_POINTS) {
            if (Character.isWhitespace(codePoint)) {
                byte[] whitespace = new String(new int[] {codePoint}, 0, 1).getBytes(UTF_8);
                assertThat(rightTrim(wrappedBuffer(concat(sequence, whitespace)))).isEqualTo(wrappedBuffer(sequence));
                assertThat(rightTrim(wrappedBuffer(concat(sequence, whitespace)), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
                assertThat(rightTrim(wrappedBuffer(concat(sequence, whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace)))).isEqualTo(wrappedBuffer(sequence));
                assertThat(rightTrim(wrappedBuffer(concat(sequence, whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace)), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
            }
        }
    }

    @Test
    public void testTrim()
    {
        assertTrim("");
        assertTrim("hello");
        assertTrim("hello world");
        assertTrim(EM_SPACE_SURROUNDED_BY_CONTINUATION_BYTE);
        // bytes just outside the ASCII whitespace ranges
        assertTrim("!hello!");
        assertTrim("\u0008hello\u001B");
        assertTrim("\u000Ehello\u0008");

        INVALID_SEQUENCES.forEach(TestSliceUtf8::assertTrim);
    }

    private static void assertTrim(String string)
    {
        assertTrim(string.getBytes(UTF_8));
    }

    private static void assertTrim(byte[] sequence)
    {
        assertThat(trim(wrappedBuffer(sequence))).isEqualTo(wrappedBuffer(sequence));
        assertThat(trim(wrappedBuffer(sequence), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
        assertThat(trim(wrappedBuffer(concat(new byte[] {'@'}, sequence, new byte[] {'@'})), new int[] {'@'})).isEqualTo(wrappedBuffer(sequence));
        for (int codePoint : ALL_CODE_POINTS) {
            if (Character.isWhitespace(codePoint)) {
                byte[] whitespace = new String(new int[] {codePoint}, 0, 1).getBytes(UTF_8);
                assertThat(trim(wrappedBuffer(concat(whitespace, sequence, whitespace)))).isEqualTo(wrappedBuffer(sequence));
                assertThat(trim(wrappedBuffer(concat(whitespace, sequence, whitespace)), WHITESPACE_CODE_POINTS)).isEqualTo(wrappedBuffer(sequence));
                assertThat(trim(wrappedBuffer(concat(whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace, sequence, whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace))))
                        .isEqualTo(wrappedBuffer(sequence));
                assertThat(trim(wrappedBuffer(concat(whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace, sequence, whitespace, new byte[] {'\r', '\n', '\t', ' '}, whitespace)), WHITESPACE_CODE_POINTS))
                        .isEqualTo(wrappedBuffer(sequence));
            }
        }
    }

    /**
     * Test invalid UTF8 encodings. We do not expect a 'correct' but none harmful result.
     */
    @Test
    public void testInvalidUtf8()
    {
        assertThat(countCodePoints(wrappedBuffer(INVALID_UTF8_1))).isEqualTo(0);
        assertThat(countCodePoints(wrappedBuffer(INVALID_UTF8_2))).isEqualTo(3);

        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_1), 0)).isEqualTo(0);
        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_1), 1)).isEqualTo(-1);

        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_2), 0)).isEqualTo(0);
        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_2), 1)).isEqualTo(2);
        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_2), 2)).isEqualTo(3);
        assertThat(offsetOfCodePoint(wrappedBuffer(INVALID_UTF8_2), 3)).isEqualTo(-1);
    }

    @Test
    public void testLengthOfCodePoint()
    {
        assertThat(lengthOfCodePointFromStartByte(START_1_BYTE)).isEqualTo(1);
        assertThat(lengthOfCodePointFromStartByte(START_2_BYTE)).isEqualTo(2);
        assertThat(lengthOfCodePointFromStartByte(START_3_BYTE)).isEqualTo(3);
        assertThat(lengthOfCodePointFromStartByte(START_4_BYTE)).isEqualTo(4);

        for (int codePoint : ALL_CODE_POINTS) {
            String string = new String(new int[] {codePoint}, 0, 1);
            assertThat(string.codePoints().count()).isEqualTo(1);

            Slice utf8 = wrappedBuffer(string.getBytes(UTF_8));
            assertThat(lengthOfCodePoint(codePoint)).isEqualTo(utf8.length());
            assertThat(lengthOfCodePoint(utf8, 0)).isEqualTo(utf8.length());
            assertThat(lengthOfCodePointSafe(utf8, 0)).isEqualTo(utf8.length());
            assertThat(lengthOfCodePointFromStartByte(utf8.getByte(0))).isEqualTo(utf8.length());

            assertThat(getCodePointAt(utf8, 0)).isEqualTo(codePoint);
            assertThat(getCodePointBefore(utf8, utf8.length())).isEqualTo(codePoint);

            assertThat(codePointToUtf8(codePoint)).isEqualTo(utf8);
        }

        for (byte[] sequence : INVALID_SEQUENCES) {
            assertThat(lengthOfCodePointSafe(wrappedBuffer(sequence), 0)).isEqualTo(sequence.length);
            assertThat(lengthOfCodePointSafe(wrappedBuffer(concat(new byte[] {'x'}, sequence)), 1)).isEqualTo(sequence.length);
            assertThat(lengthOfCodePointSafe(wrappedBuffer(concat(sequence, new byte[] {'x'})), 0)).isEqualTo(sequence.length);
        }
    }

    @Test
    public void testLengthOfNegativeCodePoint()
    {
        assertThatThrownBy(() -> lengthOfCodePoint(-1))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0xFFFFFFFF");
    }

    @Test
    public void testLengthOfOutOfRangeCodePoint()
    {
        assertThatThrownBy(() -> lengthOfCodePoint(MAX_CODE_POINT + 1))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0x110000");
    }

    @Test
    public void testLengthOfCodePointContinuationByte()
    {
        assertThatThrownBy(() -> lengthOfCodePointFromStartByte(CONTINUATION_BYTE))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xBF of code point");
    }

    @Test
    public void testLengthOfCodePoint5ByteSequence()
    {
        assertThatThrownBy(() -> lengthOfCodePointFromStartByte(START_5_BYTE))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xFB of code point");
    }

    @Test
    public void testLengthOfCodePoint6ByteByte()
    {
        assertThatThrownBy(() -> lengthOfCodePointFromStartByte(START_6_BYTE))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xFD of code point");
    }

    @Test
    public void testLengthOfCodePointFEByte()
    {
        assertThatThrownBy(() -> lengthOfCodePointFromStartByte(INVALID_FE_BYTE))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xFE of code point");
    }

    @Test
    public void testLengthOfCodePointFFByte()
    {
        assertThatThrownBy(() -> lengthOfCodePointFromStartByte(INVALID_FF_BYTE))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xFF of code point");
    }

    @Test
    public void testCodePointAtTruncated2()
    {
        assertThatThrownBy(() -> getCodePointAt(wrappedBuffer((byte) 'x', START_2_BYTE), 1))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("UTF-8 sequence truncated");
    }

    @Test
    public void testCodePointAtTruncated3()
    {
        assertThatThrownBy(() -> getCodePointAt(wrappedBuffer((byte) 'x', START_3_BYTE, CONTINUATION_BYTE), 1))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("UTF-8 sequence truncated");
    }

    @Test
    public void testCodePointAtTruncated4()
    {
        assertThatThrownBy(() -> getCodePointAt(wrappedBuffer((byte) 'x', START_4_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), 1))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("UTF-8 sequence truncated");
    }

    @Test
    public void testCodePointAt5ByteSequence()
    {
        assertThatThrownBy(() -> getCodePointAt(wrappedBuffer((byte) 'x', START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), 1))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("Illegal start 0xFB of code point");
    }

    @Test
    public void testCodePointBefore5ByteSequence()
    {
        assertThatThrownBy(() -> getCodePointBefore(wrappedBuffer((byte) 'x', START_5_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE, CONTINUATION_BYTE), 6))
                .isInstanceOf(InvalidUtf8Exception.class)
                .hasMessage("UTF-8 is not well formed");
    }

    @Test
    public void testSetNegativeCodePoint()
    {
        assertThatThrownBy(() -> setCodePointAt(-1, Slices.allocate(8), 0))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0xFFFFFFFF");
    }

    @Test
    public void testSetSurrogateCodePoint()
    {
        assertThatThrownBy(() -> setCodePointAt(MIN_SURROGATE, Slices.allocate(8), 0))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0xD800");
    }

    @Test
    public void testSetOutOfRangeCodePoint()
    {
        assertThatThrownBy(() -> setCodePointAt(MAX_CODE_POINT + 1, Slices.allocate(8), 0))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0x110000");
    }

    @Test
    public void testSetCodePointContinuationByte()
    {
        assertThatThrownBy(() -> setCodePointAt(CONTINUATION_BYTE, Slices.allocate(8), 0))
                .isInstanceOf(InvalidCodePointException.class)
                .hasMessage("Invalid code point 0xFFFFFFBF");
    }

    @Test
    public void testSetCodePointAtByteArrayInvalidRange()
    {
        byte[] utf8 = new byte[8];
        assertThatThrownBy(() -> setCodePointAt('a', utf8, 7, 2, 0))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testSliceRangeCodePointOverloads()
    {
        // Non-zero baseOffset view with valid multi-byte UTF-8 immediately before and after the slice
        byte[] payload = "éA€😀".getBytes(UTF_8); // lengths: 2, 1, 3, 4 (total 10 bytes)
        byte[] prefix = "€".getBytes(UTF_8);
        byte[] suffix = "😀".getBytes(UTF_8);
        Slice view = wrappedBuffer(concat(prefix, payload, suffix), prefix.length, payload.length);

        for (int offset = 0; offset <= view.length(); offset++) {
            for (int length = 0; length <= view.length() - offset; length++) {
                Slice expected = view.slice(offset, length);
                int rangeOffset = offset;
                int rangeLength = length;
                for (int position = -1; position <= length + 1; position++) {
                    int pos = position;
                    assertSameResultOrException(
                            () -> getCodePointAt(view, rangeOffset, rangeLength, pos),
                            () -> getCodePointAt(expected, pos));
                    assertSameResultOrException(
                            () -> getCodePointBefore(view, rangeOffset, rangeLength, pos),
                            () -> getCodePointBefore(expected, pos));
                    assertSameResultOrException(
                            () -> tryGetCodePointAt(view, rangeOffset, rangeLength, pos),
                            () -> tryGetCodePointAt(expected, pos));
                    assertSameResultOrException(
                            () -> lengthOfCodePoint(view, rangeOffset, rangeLength, pos),
                            () -> lengthOfCodePoint(expected, pos));
                    assertSameResultOrException(
                            () -> lengthOfCodePointSafe(view, rangeOffset, rangeLength, pos),
                            () -> lengthOfCodePointSafe(expected, pos));
                }
            }
        }

        // Invalid range checks on a padded sub-slice where the out-of-range bytes still fit in the backing array
        int[][] invalidRanges = {
                {-1, 1},
                {0, -1},
                {0, view.length() + 1},
                {1, view.length()},
                {view.length(), 1},
                {view.length() + 1, 0},
        };
        for (int[] range : invalidRanges) {
            int invalidOffset = range[0];
            int invalidLength = range[1];
            assertThatThrownBy(() -> getCodePointAt(view, invalidOffset, invalidLength, 0))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> getCodePointBefore(view, invalidOffset, invalidLength, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> tryGetCodePointAt(view, invalidOffset, invalidLength, 0))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> lengthOfCodePoint(view, invalidOffset, invalidLength, 0))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> lengthOfCodePointSafe(view, invalidOffset, invalidLength, 0))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
        assertThatThrownBy(() -> getCodePointBefore(view, 0, view.length(), Integer.MIN_VALUE))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    private static void assertSameResultOrException(IntSupplier actual, IntSupplier expected)
    {
        int expectedValue;
        try {
            expectedValue = expected.getAsInt();
        }
        catch (RuntimeException expectedException) {
            assertThatThrownBy(actual::getAsInt)
                    .isInstanceOf(expectedException.getClass());
            return;
        }
        assertThat(actual.getAsInt()).isEqualTo(expectedValue);
    }

    @Test
    public void testSliceRangeIsAscii()
    {
        int[] lengths = {0, 1, 2, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 130};
        for (int len : lengths) {
            byte[] backing = new byte[10 + len + 10];
            Arrays.fill(backing, (byte) 0x80);
            int baseOffset = 3;
            int offset = 4;
            for (int i = 0; i < len; i++) {
                backing[baseOffset + offset + i] = (byte) ('a' + (i % 26));
            }
            Slice view = wrappedBuffer(backing, baseOffset, offset + len + 4);
            assertThat(isAscii(view, offset, len)).isTrue();
            if (len > 0) {
                // Non-ASCII guard byte immediately before offset and at offset + len
                assertThat(isAscii(view, offset - 1, len + 1)).isFalse();
                assertThat(isAscii(view, offset, len + 1)).isFalse();
                // Flip first and last bytes in range
                backing[baseOffset + offset] = (byte) 0x80;
                assertThat(isAscii(view, offset, len)).isFalse();
                backing[baseOffset + offset] = (byte) 'a';
                backing[baseOffset + offset + len - 1] = (byte) 0xFF;
                assertThat(isAscii(view, offset, len)).isFalse();
            }
        }

        // Use a padded sub-slice so out-of-range calls stay within the backing array and exercise the Slice range check
        Slice sample = utf8Slice("!hello!").slice(1, 5);
        assertThat(isAscii(sample, sample.length(), 0)).isTrue();
        assertThat(isAscii(EMPTY_SLICE, 0, 0)).isTrue();
        assertThatThrownBy(() -> isAscii(sample, -1, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> isAscii(sample, 0, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> isAscii(sample, 0, sample.length() + 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> isAscii(sample, 1, sample.length())).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> isAscii(sample, sample.length(), 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> isAscii(sample, sample.length() + 1, 0)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testCaseAndWhitespaceTablesMatchJdkCharacter()
    {
        // Every code point must match the semantics of the original static initializer: case
        // tables return Character.to{Lower,Upper,Title}Case for non-surrogates and the Unicode
        // replacement character (U+FFFD) for surrogate code points; the white-space table
        // follows Character.isWhitespace directly (which already returns false for surrogates).
        // Running this test also forces every nested holder class to initialize, so its ~1.1M
        // code-point build runs inside the JDK test suite at least once per build.
        int[] lower = SliceUtf8.LowerCodePoints.TABLE;
        int[] upper = SliceUtf8.UpperCodePoints.TABLE;
        int[] title = SliceUtf8.TitleCodePoints.TABLE;
        boolean[] whitespace = SliceUtf8.WhitespaceCodePoints.TABLE;

        assertThat(lower.length).isEqualTo(MAX_CODE_POINT + 1);
        assertThat(upper.length).isEqualTo(MAX_CODE_POINT + 1);
        assertThat(title.length).isEqualTo(MAX_CODE_POINT + 1);
        assertThat(whitespace.length).isEqualTo(MAX_CODE_POINT + 1);

        int replacement = 0xFFFD;
        for (int codePoint = 0; codePoint <= MAX_CODE_POINT; codePoint++) {
            if (getType(codePoint) == SURROGATE) {
                if (lower[codePoint] != replacement
                        || upper[codePoint] != replacement
                        || title[codePoint] != replacement
                        || whitespace[codePoint]) {
                    fail("Surrogate code point U+%04X must map to replacement (lower=%d, upper=%d, title=%d, whitespace=%s)".formatted(
                            codePoint,
                            lower[codePoint],
                            upper[codePoint],
                            title[codePoint],
                            whitespace[codePoint]));
                }
            }
            else {
                int expectedLower = Character.toLowerCase(codePoint);
                int expectedUpper = Character.toUpperCase(codePoint);
                int expectedTitle = Character.toTitleCase(codePoint);
                boolean expectedWhitespace = Character.isWhitespace(codePoint);
                if (lower[codePoint] != expectedLower
                        || upper[codePoint] != expectedUpper
                        || title[codePoint] != expectedTitle
                        || whitespace[codePoint] != expectedWhitespace) {
                    fail("Code point U+%04X mismatch (lower %d vs %d, upper %d vs %d, title %d vs %d, whitespace %s vs %s)".formatted(
                            codePoint,
                            lower[codePoint], expectedLower,
                            upper[codePoint], expectedUpper,
                            title[codePoint], expectedTitle,
                            whitespace[codePoint], expectedWhitespace));
                }
            }
        }
    }
}
