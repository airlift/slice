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

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static io.airlift.slice.ByteSet.KIND_ALL;
import static io.airlift.slice.ByteSet.KIND_ANY2;
import static io.airlift.slice.ByteSet.KIND_ANY4;
import static io.airlift.slice.ByteSet.KIND_EMPTY;
import static io.airlift.slice.ByteSet.KIND_RANGE;
import static io.airlift.slice.ByteSet.KIND_RANGE_ZERO_PLUS2;
import static io.airlift.slice.ByteSet.KIND_SHUFTI;
import static io.airlift.slice.ByteSet.KIND_SINGLE;
import static io.airlift.slice.ByteSet.KIND_UNIQUE_LOW_NIBBLE;
import static io.airlift.slice.ByteSet.KIND_UNIVERSAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestByteSet
{
    private static final ByteSet JSON_STRING_STOP = ByteSet.builder()
            .addRange(0x00, 0x1F)
            .add('"')
            .add('\\')
            .addRange(0x80, 0xFF)
            .build();

    private static final ByteSet CSV_DELIMITERS = ByteSet.builder()
            .addAscii(",\"\r\n")
            .build();

    private static final ByteSet URL_UNRESERVED = ByteSet.builder()
            .addRange('A', 'Z')
            .addRange('a', 'z')
            .addRange('0', '9')
            .addAscii("-._~")
            .build();

    @Test
    public void testFactoriesAndBuilder()
    {
        assertThat(ByteSet.empty().isEmpty()).isTrue();
        assertThat(ByteSet.empty().size()).isEqualTo(0);
        assertThat(ByteSet.empty().kind).isEqualTo(KIND_EMPTY);
        assertThat(ByteSet.empty().complement()).isEqualTo(ByteSet.all());
        assertThat(ByteSet.empty().toString()).isEqualTo("[]");

        assertThat(ByteSet.all().isEmpty()).isFalse();
        assertThat(ByteSet.all().size()).isEqualTo(256);
        assertThat(ByteSet.all().kind).isEqualTo(KIND_ALL);
        assertThat(ByteSet.all().complement()).isEqualTo(ByteSet.empty());
        assertThat(ByteSet.all().toString()).isEqualTo("[0x00-0xff]");
        assertThat(JSON_STRING_STOP.toString()).isEqualTo("[0x00-0x1f, 0x22, 0x5c, 0x80-0xff]");

        ByteSet digits = ByteSet.range('0', '9');
        assertThat(digits.size()).isEqualTo(10);
        assertThat(digits.contains('0')).isTrue();
        assertThat(digits.contains((byte) '9')).isTrue();
        assertThat(digits.contains('/')).isFalse();
        assertThat(digits.contains(':')).isFalse();

        ByteSet built = ByteSet.builder()
                .addRange('a', 'f')
                .add((byte) 0xFF)
                .add(0x80)
                .addAll(new byte[] {'X', 'Y'})
                .addAll(digits)
                .remove('b')
                .remove((byte) 'Y')
                .removeRange('2', '7')
                .removeAll(ByteSet.of((byte) 'e'))
                .build();

        assertThat(built.contains('a')).isTrue();
        assertThat(built.contains('b')).isFalse();
        assertThat(built.contains('e')).isFalse();
        assertThat(built.contains('f')).isTrue();
        assertThat(built.contains('1')).isTrue();
        assertThat(built.contains('2')).isFalse();
        assertThat(built.contains('7')).isFalse();
        assertThat(built.contains('8')).isTrue();
        assertThat(built.contains('X')).isTrue();
        assertThat(built.contains('Y')).isFalse();
        assertThat(built.contains(0x80)).isTrue();
        assertThat(built.contains((byte) 0xFF)).isTrue();
        assertThat(built.contains(0xFF)).isTrue();

        // Builder.complement() produces the exact complement
        ByteSet builtComplement = ByteSet.builder().addAll(built).complement().build();
        assertThat(builtComplement).isEqualTo(built.complement());
        for (int b = 0; b < 256; b++) {
            assertThat(builtComplement.contains(b)).isEqualTo(!built.contains(b));
        }

        // equals & hashCode distinguish every 64-bit word including 0xC0..0xFF
        ByteSet same = ByteSet.builder().addAll(built).build();
        assertThat(same).isEqualTo(built);
        assertThat(same.hashCode()).isEqualTo(built.hashCode());
        assertThat(ByteSet.of((byte) 0xC0)).isNotEqualTo(ByteSet.of((byte) 0xC1));
        assertThat(ByteSet.of((byte) 0xFE)).isNotEqualTo(ByteSet.of((byte) 0xFF));

        // Failed addAscii leaves builder state unchanged
        ByteSet.Builder atomicBuilder = ByteSet.builder().add('z');
        assertThatThrownBy(() -> atomicBuilder.addAscii("|é")).isInstanceOf(IllegalArgumentException.class);
        assertThat(atomicBuilder.build()).isEqualTo(ByteSet.of((byte) 'z'));
    }

    @Test
    public void testStrategySelection()
    {
        assertThat(ByteSet.empty().kind).isEqualTo(KIND_EMPTY);
        assertThat(ByteSet.all().kind).isEqualTo(KIND_ALL);
        assertThat(ByteSet.of((byte) 'x').kind).isEqualTo(KIND_SINGLE);
        assertThat(ByteSet.of((byte) '\r', (byte) '\n').kind).isEqualTo(KIND_ANY2);

        // 3..4 bytes with colliding low nibbles (0x20, 0x30, 0x40, 0x50) -> KIND_ANY4
        ByteSet colliding3 = ByteSet.of((byte) 0x20, (byte) 0x30, (byte) 0x40);
        assertThat(colliding3.kind).isEqualTo(KIND_ANY4);
        ByteSet colliding4 = ByteSet.of((byte) 0x20, (byte) 0x30, (byte) 0x40, (byte) 0x50);
        assertThat(colliding4.kind).isEqualTo(KIND_ANY4);

        // Cyclic contiguous ranges (zero-bias and biased) -> KIND_RANGE
        ByteSet highAndControl = ByteSet.builder().addRange(0x80, 0xFF).addRange(0x00, 0x1F).build();
        assertThat(highAndControl.kind).isEqualTo(KIND_RANGE);
        assertThat(highAndControl.inverted).isFalse();

        ByteSet asciiDigits = ByteSet.range('0', '9');
        assertThat(asciiDigits.kind).isEqualTo(KIND_RANGE);

        // Zero-bias range + 1 or 2 extra bytes -> KIND_RANGE_ZERO_PLUS2
        ByteSet zeroPlus1 = ByteSet.builder().addRange(0x80, 0xFF).addRange(0x00, 0x1F).add('"').build();
        assertThat(zeroPlus1.kind).isEqualTo(KIND_RANGE_ZERO_PLUS2);

        assertThat(JSON_STRING_STOP.kind).isEqualTo(KIND_RANGE_ZERO_PLUS2);
        assertThat(JSON_STRING_STOP.inverted).isFalse();

        // Adjacent extra byte 0x7F before 0x80 still selects KIND_RANGE_ZERO_PLUS2
        ByteSet adjacentDel = ByteSet.builder().addRange(0x00, 0x1F).add('"').addRange(0x7F, 0xFF).build();
        assertThat(adjacentDel.kind).isEqualTo(KIND_RANGE_ZERO_PLUS2);
        assertThat(adjacentDel.inverted).isFalse();

        // 5 bytes with unique low nibbles -> KIND_UNIQUE_LOW_NIBBLE
        ByteSet unique5 = ByteSet.of((byte) 0x21, (byte) 0x32, (byte) 0x43, (byte) 0x54, (byte) 0x65);
        assertThat(unique5.kind).isEqualTo(KIND_UNIQUE_LOW_NIBBLE);

        // ASCII URL unreserved -> Shufti (row-compressed)
        assertThat(URL_UNRESERVED.kind).isEqualTo(KIND_SHUFTI);

        // >8 distinct non-zero rows and <=8 distinct non-zero columns -> Shufti (column-compressed)
        assertThat(buildColumnCompressedShuftiSet().kind).isEqualTo(KIND_SHUFTI);

        // Complement inversion selects cheaper kernel
        ByteSet allExceptQuote = ByteSet.of((byte) '"').complement();
        assertThat(allExceptQuote.kind).isEqualTo(KIND_SINGLE);
        assertThat(allExceptQuote.inverted).isTrue();

        // Inverted Shufti: direct requires UNIVERSAL (>8 distinct rows and >8 distinct cols), complement fits SHUFTI
        ByteSet invertedShufti = buildInvertedShuftiSet();
        assertThat(invertedShufti.kind).isEqualTo(KIND_SHUFTI);
        assertThat(invertedShufti.inverted).isTrue();

        // Adversarial set requiring universal 256-bit bitmap lookup (>8 distinct rows and >8 distinct columns)
        ByteSet universal = buildAdversarialUniversalSet();
        assertThat(universal.kind).isEqualTo(KIND_UNIVERSAL);
    }

    @Test
    public void testAllSpecializationsExhaustively()
    {
        List<ByteSet> sets = List.of(
                ByteSet.empty(),
                ByteSet.all(),
                ByteSet.of((byte) 0x00),
                ByteSet.of((byte) 0x7F),
                ByteSet.of((byte) 0x80),
                ByteSet.of((byte) 0xFF),
                ByteSet.of((byte) '\r', (byte) '\n'),
                ByteSet.of((byte) 0x00, (byte) 0x80),
                ByteSet.of((byte) ' ', (byte) '\t', (byte) '\n'),
                ByteSet.of((byte) 0x20, (byte) 0x30, (byte) 0x40, (byte) 0x50),
                CSV_DELIMITERS,
                ByteSet.range(0x00, 0x1F),
                ByteSet.range(0x80, 0xFF),
                ByteSet.builder().addRange(0x80, 0xFF).addRange(0x00, 0x1F).build(),
                ByteSet.range('0', '9'),
                ByteSet.builder().addRange(0x80, 0xFF).addRange(0x00, 0x1F).add('"').build(),
                ByteSet.builder().addRange(0x80, 0xFF).addRange(0x00, 0x1F).add(0x7F).build(),
                ByteSet.builder().addRange(0x00, 0x1F).add('"').addRange(0x7F, 0xFF).build(),
                ByteSet.builder().addRange(0x80, 0xA0).add(0xF0).build(),
                JSON_STRING_STOP,
                ByteSet.builder().addRange(0x80, 0xA0).add(0xC0).add(0xE0).build(),
                ByteSet.builder().addRange('0', '9').add('-').build(),
                ByteSet.builder().addRange('a', 'z').add('_').add('-').build(),
                ByteSet.of((byte) 0x21, (byte) 0x32, (byte) 0x43, (byte) 0x54, (byte) 0x65),
                ByteSet.of((byte) 0x00, (byte) 0x11, (byte) 0x22, (byte) 0x33, (byte) 0x44, (byte) 0x85),
                URL_UNRESERVED,
                buildColumnCompressedShuftiSet(),
                buildInvertedShuftiSet(),
                buildAdversarialUniversalSet());

        for (ByteSet set : sets) {
            ByteSet complement = set.complement();
            for (int b = 0; b < 256; b++) {
                assertThat(complement.contains(b))
                        .as("complement membership for byte 0x%02x in %s", b, set)
                        .isEqualTo(!set.contains(b));
            }
            verifySetExhaustively(set);
            verifySetExhaustively(complement);
        }
    }

    @Test
    public void testRandomFuzzSets()
    {
        Random rng = new Random(0x51C3_B7E5L);
        int[] testLengths = {0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 47, 63, 64, 65, 95, 127, 128, 129, 255, 256, 257, 311};

        for (int trial = 0; trial < 200; trial++) {
            boolean[] membership = new boolean[256];
            ByteSet.Builder builder = ByteSet.builder();
            int density = trial % 16 == 0 ? 1 + rng.nextInt(4) : 1 + rng.nextInt(254);
            for (int i = 0; i < density; i++) {
                int b = rng.nextInt(256);
                membership[b] = true;
                builder.add(b);
            }
            ByteSet set = builder.build();

            for (int b = 0; b < 256; b++) {
                assertThat(set.contains(b)).isEqualTo(membership[b]);
                assertThat(set.contains((byte) b)).isEqualTo(membership[b]);
            }

            for (int len : testLengths) {
                int baseOffset = rng.nextInt(13);
                int subOffset = rng.nextInt(9);
                int total = baseOffset + subOffset + len + 17;
                byte[] backing = new byte[total];
                rng.nextBytes(backing);

                Slice view = Slices.wrappedBuffer(backing, baseOffset, subOffset + len + 5);

                int expectedAny = scalarIndexOfAny(backing, baseOffset + subOffset, len, membership);
                int expectedExcept = scalarIndexOfAnyExcept(backing, baseOffset + subOffset, len, membership);

                int expectedSliceAny = expectedAny < 0 ? -1 : expectedAny - baseOffset;
                int expectedSliceExcept = expectedExcept < 0 ? -1 : expectedExcept - baseOffset;
                assertThat(view.indexOfAnyByte(set, subOffset, len)).isEqualTo(expectedSliceAny);
                assertThat(view.indexOfAnyByteExcept(set, subOffset, len)).isEqualTo(expectedSliceExcept);
            }
        }
    }

    @Test
    public void testSliceViewUnboundedAndBounded()
    {
        Slice whole = Slices.utf8Slice("\"hello\\\"world\"\u0001tail");

        assertThat(whole.indexOfAnyByte(JSON_STRING_STOP)).isEqualTo(0);
        assertThat(whole.indexOfAnyByte(JSON_STRING_STOP, 1)).isEqualTo(6);
        assertThat(whole.indexOfAnyByte(JSON_STRING_STOP, 1, whole.length() - 1)).isEqualTo(6);
        assertThat(whole.indexOfAnyByte(JSON_STRING_STOP, 1, 5)).isEqualTo(-1);
        assertThat(whole.indexOfAnyByte(JSON_STRING_STOP, whole.length())).isEqualTo(-1);

        // Non-zero baseOffset view
        Slice sub = whole.slice(1, whole.length() - 2);
        assertThat(sub.byteArrayOffset()).isEqualTo(1);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP)).isEqualTo(5);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, 0)).isEqualTo(5);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, 7)).isEqualTo(12);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, sub.length())).isEqualTo(-1);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, 0, 5)).isEqualTo(-1);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, 7, 5)).isEqualTo(-1);
        assertThat(sub.indexOfAnyByte(JSON_STRING_STOP, 7, 6)).isEqualTo(12);

        assertThat(sub.indexOfAnyByteExcept(ByteSet.range('a', 'z'))).isEqualTo(5);
        assertThat(sub.indexOfAnyByteExcept(ByteSet.range('a', 'z'), 0)).isEqualTo(5);
        assertThat(sub.indexOfAnyByteExcept(ByteSet.range('a', 'z'), 7)).isEqualTo(12);
        assertThat(sub.indexOfAnyByteExcept(ByteSet.range('a', 'z'), sub.length())).isEqualTo(-1);
        assertThat(sub.indexOfAnyByteExcept(ByteSet.range('a', 'z'), 0, 5)).isEqualTo(-1);

        // Offset-only overloads must stop at the sub-slice end even when a match lies immediately after the view
        Slice canaryAny = Slices.wrappedBuffer(new byte[] {'x', 0, 0, 'x'}, 1, 2);
        assertThat(canaryAny.indexOfAnyByte(ByteSet.of((byte) 'x'), 0)).isEqualTo(-1);
        assertThat(canaryAny.indexOfAnyByte(ByteSet.of((byte) 'x'), 1)).isEqualTo(-1);

        Slice canaryExcept = Slices.wrappedBuffer(new byte[] {0, 'x', 'x', 0}, 1, 2);
        assertThat(canaryExcept.indexOfAnyByteExcept(ByteSet.of((byte) 'x'), 0)).isEqualTo(-1);
        assertThat(canaryExcept.indexOfAnyByteExcept(ByteSet.of((byte) 'x'), 1)).isEqualTo(-1);

        // Empty slice
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByte(ByteSet.all())).isEqualTo(-1);
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByte(ByteSet.all(), 0)).isEqualTo(-1);
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByteExcept(ByteSet.empty())).isEqualTo(-1);
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByteExcept(ByteSet.empty(), 0)).isEqualTo(-1);
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByte(ByteSet.all(), 0, 0)).isEqualTo(-1);
        assertThat(Slices.EMPTY_SLICE.indexOfAnyByteExcept(ByteSet.empty(), 0, 0)).isEqualTo(-1);
    }

    @Test
    public void testArgumentValidation()
    {
        assertThatThrownBy(() -> ByteSet.builder().add(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().add(256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().remove(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().remove(256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().addRange(10, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().addRange(-1, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().addRange(0, 256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().removeRange(10, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().removeRange(-1, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().removeRange(0, 256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.builder().addAscii("héllo")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ByteSet.range(200, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JSON_STRING_STOP.contains(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JSON_STRING_STOP.contains(256)).isInstanceOf(IllegalArgumentException.class);

        Slice slice = Slices.wrappedBuffer(new byte[10]);

        assertThatThrownBy(() -> slice.indexOfAnyByte(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(null, 0)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(null, 0, 5)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(null, 0)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(null, 0, 5)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(JSON_STRING_STOP, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(JSON_STRING_STOP, 11)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(JSON_STRING_STOP, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(JSON_STRING_STOP, 11)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(JSON_STRING_STOP, -1, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte(JSON_STRING_STOP, 5, 6)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByteExcept(JSON_STRING_STOP, 0, 11)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    private static void verifySetExhaustively(ByteSet set)
    {
        boolean[] membership = new boolean[256];
        int memberSample = -1;
        int nonMemberSample = -1;
        for (int b = 0; b < 256; b++) {
            boolean in = set.contains(b);
            assertThat(set.contains((byte) b)).isEqualTo(in);
            membership[b] = in;
            if (in && memberSample < 0) {
                memberSample = b;
            }
            if (!in && nonMemberSample < 0) {
                nonMemberSample = b;
            }
        }

        // Verify all 256 byte values individually inside a 70-byte buffer
        if (nonMemberSample >= 0) {
            byte fill = (byte) nonMemberSample;
            for (int b = 0; b < 256; b++) {
                byte[] buf = new byte[70];
                Arrays.fill(buf, fill);
                buf[37] = (byte) b;
                int expected = membership[b] ? 37 : -1;
                assertThat(Slices.wrappedBuffer(buf).indexOfAnyByte(set)).isEqualTo(expected);
            }
        }
        if (memberSample >= 0) {
            byte fill = (byte) memberSample;
            for (int b = 0; b < 256; b++) {
                byte[] buf = new byte[70];
                Arrays.fill(buf, fill);
                buf[37] = (byte) b;
                int expected = !membership[b] ? 37 : -1;
                assertThat(Slices.wrappedBuffer(buf).indexOfAnyByteExcept(set)).isEqualTo(expected);
            }
        }

        // Sweep every position in a 600-byte buffer (covers all 4 unrolled blocks even at 512-bit width)
        // plus adjacent-vector double-hit ordering across 16/32/64-byte lane boundaries.
        if (memberSample >= 0 && nonMemberSample >= 0) {
            int sweepLen = 600;
            int sweepOffset = 7;
            byte[] bufAny = new byte[sweepOffset + sweepLen + 16];
            Arrays.fill(bufAny, (byte) memberSample);
            Arrays.fill(bufAny, sweepOffset, sweepOffset + sweepLen, (byte) nonMemberSample);
            Slice viewAny = Slices.wrappedBuffer(bufAny, sweepOffset, sweepLen);

            byte[] bufExcept = new byte[sweepOffset + sweepLen + 16];
            Arrays.fill(bufExcept, (byte) nonMemberSample);
            Arrays.fill(bufExcept, sweepOffset, sweepOffset + sweepLen, (byte) memberSample);
            Slice viewExcept = Slices.wrappedBuffer(bufExcept, sweepOffset, sweepLen);

            for (int pos = 0; pos < sweepLen; pos++) {
                bufAny[sweepOffset + pos] = (byte) memberSample;
                assertThat(viewAny.indexOfAnyByte(set))
                        .as("sweep any kind=%s inv=%s pos=%s", set.kind, set.inverted, pos)
                        .isEqualTo(pos);
                bufAny[sweepOffset + pos] = (byte) nonMemberSample;

                bufExcept[sweepOffset + pos] = (byte) nonMemberSample;
                assertThat(viewExcept.indexOfAnyByteExcept(set))
                        .as("sweep except kind=%s inv=%s pos=%s", set.kind, set.inverted, pos)
                        .isEqualTo(pos);
                bufExcept[sweepOffset + pos] = (byte) memberSample;
            }

            // Two hits in adjacent vectors: earlier hit must always win across all 4 unrolled blocks
            int[] widths = {16, 32, 64};
            for (int w : widths) {
                for (int block = 1; block <= 5; block++) {
                    int first = block * w - 1;
                    int second = block * w;
                    if (second < sweepLen) {
                        bufAny[sweepOffset + first] = (byte) memberSample;
                        bufAny[sweepOffset + second] = (byte) memberSample;
                        assertThat(viewAny.indexOfAnyByte(set)).isEqualTo(first);
                        bufAny[sweepOffset + first] = (byte) nonMemberSample;
                        bufAny[sweepOffset + second] = (byte) nonMemberSample;

                        bufExcept[sweepOffset + first] = (byte) nonMemberSample;
                        bufExcept[sweepOffset + second] = (byte) nonMemberSample;
                        assertThat(viewExcept.indexOfAnyByteExcept(set)).isEqualTo(first);
                        bufExcept[sweepOffset + first] = (byte) memberSample;
                        bufExcept[sweepOffset + second] = (byte) memberSample;
                    }
                }
            }
        }

        // Test lengths around every SWAR, 128-bit, 256-bit, 512-bit, and 4x-unrolled boundary
        int[] lengths = {
                0, 1, 2, 3, 7, 8, 9, 14, 15, 16, 17, 23, 24, 31, 32, 33,
                47, 48, 63, 64, 65, 79, 80, 95, 96, 127, 128, 129, 144, 192, 255, 256, 257, 320
        };
        int[] offsets = {0, 1, 7, 13};

        for (int offset : offsets) {
            for (int len : lengths) {
                byte[] bufAny = new byte[offset + len + 16];
                if (memberSample >= 0) {
                    Arrays.fill(bufAny, (byte) memberSample);
                }
                if (nonMemberSample >= 0) {
                    Arrays.fill(bufAny, offset, offset + len, (byte) nonMemberSample);
                }
                Slice viewAny = Slices.wrappedBuffer(bufAny, offset, len);

                int expectedAbsentAny = scalarIndexOfAny(bufAny, offset, len, membership);
                assertThat(viewAny.indexOfAnyByte(set)).isEqualTo(expectedAbsentAny < 0 ? -1 : expectedAbsentAny - offset);

                if (memberSample >= 0 && nonMemberSample >= 0 && len > 0) {
                    int[] positions = {0, Math.min(1, len - 1), len / 2, Math.max(0, len - 2), len - 1};
                    for (int pos : positions) {
                        bufAny[offset + pos] = (byte) memberSample;
                        assertThat(viewAny.indexOfAnyByte(set))
                                .as("any kind=%s inv=%s offset=%s len=%s pos=%s", set.kind, set.inverted, offset, len, pos)
                                .isEqualTo(pos);
                        bufAny[offset + pos] = (byte) nonMemberSample;
                    }
                }

                byte[] bufExcept = new byte[offset + len + 16];
                if (nonMemberSample >= 0) {
                    Arrays.fill(bufExcept, (byte) nonMemberSample);
                }
                if (memberSample >= 0) {
                    Arrays.fill(bufExcept, offset, offset + len, (byte) memberSample);
                }
                Slice viewExcept = Slices.wrappedBuffer(bufExcept, offset, len);

                int expectedAbsentExcept = scalarIndexOfAnyExcept(bufExcept, offset, len, membership);
                assertThat(viewExcept.indexOfAnyByteExcept(set)).isEqualTo(expectedAbsentExcept < 0 ? -1 : expectedAbsentExcept - offset);

                if (memberSample >= 0 && nonMemberSample >= 0 && len > 0) {
                    int[] positions = {0, Math.min(1, len - 1), len / 2, Math.max(0, len - 2), len - 1};
                    for (int pos : positions) {
                        bufExcept[offset + pos] = (byte) nonMemberSample;
                        assertThat(viewExcept.indexOfAnyByteExcept(set))
                                .as("except kind=%s inv=%s offset=%s len=%s pos=%s", set.kind, set.inverted, offset, len, pos)
                                .isEqualTo(pos);
                        bufExcept[offset + pos] = (byte) memberSample;
                    }
                }
            }
        }
    }

    private static ByteSet buildColumnCompressedShuftiSet()
    {
        // 12 distinct non-zero rows (row masks 1..12) and 4 non-zero columns -> exercises transposed column-compressed Shufti
        ByteSet.Builder builder = ByteSet.builder();
        for (int hi = 0; hi < 12; hi++) {
            int rowMask = hi + 1;
            for (int lo = 0; lo < 4; lo++) {
                if ((rowMask & (1 << lo)) != 0) {
                    builder.add((hi << 4) | lo);
                }
            }
        }
        return builder.build();
    }

    private static ByteSet buildInvertedShuftiSet()
    {
        // Complement has 8 distinct non-zero rows (hi = 0..7) and 9+ distinct non-zero columns (fits row-compressed SHUFTI).
        // Direct set adds 0xFFFF in rows 8..15 -> 9 distinct non-zero rows and 9+ distinct non-zero columns (UNIVERSAL),
        // so the compiler selects inverted SHUFTI.
        int[] rowMasks = {0x0003, 0x0006, 0x000C, 0x0018, 0x0030, 0x0060, 0x00C0, 0x0380};
        ByteSet.Builder builder = ByteSet.builder();
        for (int hi = 0; hi < 8; hi++) {
            int mask = rowMasks[hi];
            for (int lo = 0; lo < 16; lo++) {
                if ((mask & (1 << lo)) != 0) {
                    builder.add((hi << 4) | lo);
                }
            }
        }
        return builder.complement().build();
    }

    private static ByteSet buildAdversarialUniversalSet()
    {
        // Diagonal + shifted diagonal across all 16 rows and 16 columns -> 16 distinct rows and 16 distinct columns
        ByteSet.Builder builder = ByteSet.builder();
        for (int i = 0; i < 16; i++) {
            builder.add((i << 4) | i);
            builder.add((i << 4) | ((i + 1) & 0xF));
            builder.add((i << 4) | ((i + 5) & 0xF));
        }
        return builder.build();
    }

    private static int scalarIndexOfAny(byte[] bytes, int offset, int length, boolean[] membership)
    {
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            if (membership[bytes[i] & 0xFF]) {
                return i;
            }
        }
        return -1;
    }

    private static int scalarIndexOfAnyExcept(byte[] bytes, int offset, int length, boolean[] membership)
    {
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            if (!membership[bytes[i] & 0xFF]) {
                return i;
            }
        }
        return -1;
    }
}
