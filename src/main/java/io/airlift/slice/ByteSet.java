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

import java.lang.invoke.VarHandle;

import static java.lang.Long.numberOfTrailingZeros;
import static java.lang.invoke.MethodHandles.byteArrayViewVarHandle;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

/**
 * Immutable, precompiled set of byte values optimized for allocation-free vectorized
 * searches across {@link Slice} instances.
 *
 * <p>At construction time, the 256-bit membership bitmap and its complement are analyzed
 * to select the lowest-cost search strategy (direct equality, cyclic range, zero-bias
 * range plus up to two discrete bytes, unique-low-nibble lookup, two-table nibble shufti,
 * or a universal 256-bit vectorized bitmap lookup). Instances should be constructed once
 * and reused across searches (for example, stored in {@code static final} fields).
 */
public final class ByteSet
{
    static final boolean HAS_VECTOR_API = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();
    private static final VarHandle LONG_LE = byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    private static final int VECTOR_SEARCH_THRESHOLD = 16;

    static final int KIND_EMPTY = 0;
    static final int KIND_ALL = 1;
    static final int KIND_SINGLE = 2;
    static final int KIND_ANY2 = 3;
    static final int KIND_ANY4 = 4;
    static final int KIND_RANGE = 5;
    static final int KIND_RANGE_ZERO_PLUS2 = 6;
    static final int KIND_UNIQUE_LOW_NIBBLE = 7;
    static final int KIND_SHUFTI = 8;
    static final int KIND_UNIVERSAL = 9;

    private static final int COST_SINGLE = 1;
    private static final int COST_RANGE = 2;
    private static final int COST_ANY2 = 3;
    private static final int COST_RANGE_ZERO_PLUS2 = 4;
    private static final int COST_UNIQUE_LOW_NIBBLE = 5;
    // When lookup species is narrower than the comparison species (e.g. 128-bit lookups on 256-bit AVX2),
    // 3..4 full-width comparisons match or beat a narrower table lookup.
    private static final int COST_ANY4_WIDE = 5;
    private static final int COST_ANY4 = 6;
    private static final int COST_SHUFTI = 7;
    private static final int COST_UNIVERSAL = 8;

    private static final long LO_BITS_MASK = 0x7F7F7F7F_7F7F7F7FL;
    private static final long HI_BITS_MASK = 0x80808080_80808080L;
    private static final long ONES_MASK = 0x01010101_01010101L;

    private static final ByteSet EMPTY = new ByteSet(KIND_EMPTY, false, 0L, 0L, 0L, 0L, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, null, null);
    private static final ByteSet ALL = new ByteSet(KIND_ALL, false, -1L, -1L, -1L, -1L, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, null, null);

    final int kind;
    final boolean inverted;

    // Exact 256-bit membership bitmap (never inverted)
    final long w0;
    final long w1;
    final long w2;
    final long w3;

    // Precompiled kernel parameters (match the set when !inverted, or its complement when inverted)
    final byte bias;
    final byte threshold;
    final byte b0;
    final byte b1;
    final byte b2;
    final byte b3;
    final byte[] lut0;
    final byte[] lut1;

    // Precomputed SWAR constants for short-input and no-vector fallbacks
    private final boolean swarFastZeroRange;
    private final long biasPattern;
    private final long thresholdPattern;
    private final long p0;
    private final long p1;

    private ByteSet(
            int kind,
            boolean inverted,
            long w0,
            long w1,
            long w2,
            long w3,
            byte bias,
            byte threshold,
            byte b0,
            byte b1,
            byte b2,
            byte b3,
            byte[] lut0,
            byte[] lut1)
    {
        this.kind = kind;
        this.inverted = inverted;
        this.w0 = w0;
        this.w1 = w1;
        this.w2 = w2;
        this.w3 = w3;
        this.bias = bias;
        this.threshold = threshold;
        this.b0 = b0;
        this.b1 = b1;
        this.b2 = b2;
        this.b3 = b3;
        this.lut0 = lut0;
        this.lut1 = lut1;

        this.swarFastZeroRange = kind == KIND_RANGE_ZERO_PLUS2 && threshold >= 0 && b0 >= 0 && b1 >= 0;
        this.biasPattern = repeat(bias);
        this.thresholdPattern = repeat(threshold);
        this.p0 = repeat(b0);
        this.p1 = repeat(b1);
    }

    /**
     * Returns an empty {@code ByteSet}.
     */
    public static ByteSet empty()
    {
        return EMPTY;
    }

    /**
     * Returns a {@code ByteSet} containing all 256 byte values.
     */
    public static ByteSet all()
    {
        return ALL;
    }

    /**
     * Returns a {@code ByteSet} containing the specified byte values.
     */
    public static ByteSet of(byte... bytes)
    {
        requireNonNull(bytes, "bytes is null");
        return builder().addAll(bytes).build();
    }

    /**
     * Returns a {@code ByteSet} containing all unsigned byte values in the inclusive range
     * {@code [minInclusive, maxInclusive]}.
     *
     * @throws IllegalArgumentException if either bound is outside {@code [0, 255]} or {@code minInclusive > maxInclusive}
     */
    public static ByteSet range(int minInclusive, int maxInclusive)
    {
        return builder().addRange(minInclusive, maxInclusive).build();
    }

    /**
     * Returns a new {@link Builder} for constructing a {@code ByteSet}.
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Returns {@code true} if this set contains the specified byte value.
     */
    public boolean contains(byte value)
    {
        return bitmapContains(w0, w1, w2, w3, value);
    }

    /**
     * Returns {@code true} if this set contains the specified unsigned byte value in {@code [0, 255]}.
     *
     * @throws IllegalArgumentException if {@code value} is outside {@code [0, 255]}
     */
    public boolean contains(int value)
    {
        checkByteRange(value);
        return bitmapContains(w0, w1, w2, w3, (byte) value);
    }

    /**
     * Returns {@code true} if this set contains no byte values.
     */
    public boolean isEmpty()
    {
        return kind == KIND_EMPTY;
    }

    /**
     * Returns the number of distinct byte values contained in this set (between {@code 0} and {@code 256}).
     */
    public int size()
    {
        return Long.bitCount(w0) + Long.bitCount(w1) + Long.bitCount(w2) + Long.bitCount(w3);
    }

    /**
     * Returns a {@code ByteSet} containing every byte value not in this set.
     */
    public ByteSet complement()
    {
        return compile(~w0, ~w1, ~w2, ~w3);
    }

    int indexOfAnyUnchecked(byte[] bytes, int start, int end)
    {
        if (start >= end) {
            return -1;
        }
        return scan(bytes, start, end, inverted);
    }

    int indexOfAnyExceptUnchecked(byte[] bytes, int start, int end)
    {
        if (start >= end) {
            return -1;
        }
        return scan(bytes, start, end, !inverted);
    }

    private int scan(byte[] bytes, int start, int end, boolean except)
    {
        if (kind == KIND_EMPTY) {
            return except ? start : -1;
        }
        if (kind == KIND_ALL) {
            return except ? -1 : start;
        }
        if (HAS_VECTOR_API && end - start >= VECTOR_SEARCH_THRESHOLD) {
            return ByteSetVector.indexOf(this, bytes, start, end, except);
        }
        return scanFallback(bytes, start, end, except);
    }

    private int scanFallback(byte[] bytes, int start, int end, boolean except)
    {
        if (end - start >= Long.BYTES) {
            if (kind == KIND_SINGLE) {
                return except ? swarExcept1(bytes, start, end) : swarAny1(bytes, start, end);
            }
            if (kind == KIND_ANY2) {
                return except ? swarExcept2(bytes, start, end) : swarAny2(bytes, start, end);
            }
            if (kind == KIND_RANGE) {
                return swarRange(bytes, start, end, except);
            }
            if (!except && swarFastZeroRange) {
                return swarRangeZeroPlus2Fast(bytes, start, end);
            }
        }
        boolean wantMember = except == inverted;
        for (int pos = start; pos < end; pos++) {
            if (bitmapContains(w0, w1, w2, w3, bytes[pos]) == wantMember) {
                return pos;
            }
        }
        return -1;
    }

    private int swarAny1(byte[] bytes, int pos, int end)
    {
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long matches = matchByte((long) LONG_LE.get(bytes, pos), p0);
            if (matches != 0) {
                return pos + (numberOfTrailingZeros(matches) >>> 3);
            }
        }
        long matches = matchByte((long) LONG_LE.get(bytes, lastStart), p0);
        return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
    }

    private int swarExcept1(byte[] bytes, int pos, int end)
    {
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long diff = (long) LONG_LE.get(bytes, pos) ^ p0;
            if (diff != 0) {
                return pos + (numberOfTrailingZeros(diff) >>> 3);
            }
        }
        long diff = (long) LONG_LE.get(bytes, lastStart) ^ p0;
        return diff != 0 ? lastStart + (numberOfTrailingZeros(diff) >>> 3) : -1;
    }

    private int swarAny2(byte[] bytes, int pos, int end)
    {
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long word = (long) LONG_LE.get(bytes, pos);
            long matches = matchByte(word, p0) | matchByte(word, p1);
            if (matches != 0) {
                return pos + (numberOfTrailingZeros(matches) >>> 3);
            }
        }
        long word = (long) LONG_LE.get(bytes, lastStart);
        long matches = matchByte(word, p0) | matchByte(word, p1);
        return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
    }

    private int swarExcept2(byte[] bytes, int pos, int end)
    {
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long word = (long) LONG_LE.get(bytes, pos);
            long nonMatches = (~(matchByteCarryFree(word, p0) | matchByteCarryFree(word, p1))) & HI_BITS_MASK;
            if (nonMatches != 0) {
                return pos + (numberOfTrailingZeros(nonMatches) >>> 3);
            }
        }
        long word = (long) LONG_LE.get(bytes, lastStart);
        long nonMatches = (~(matchByteCarryFree(word, p0) | matchByteCarryFree(word, p1))) & HI_BITS_MASK;
        return nonMatches != 0 ? lastStart + (numberOfTrailingZeros(nonMatches) >>> 3) : -1;
    }

    private int swarRange(byte[] bytes, int pos, int end, boolean except)
    {
        long unsignedLimit = thresholdPattern ^ HI_BITS_MASK;
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long word = (long) LONG_LE.get(bytes, pos);
            if (bias != 0) {
                word = addBytesCarryFree(word, biasPattern);
            }
            long mask = lessThanSignedCarryFree(word, unsignedLimit);
            if (except) {
                mask = (~mask) & HI_BITS_MASK;
            }
            if (mask != 0) {
                return pos + (numberOfTrailingZeros(mask) >>> 3);
            }
        }
        long word = (long) LONG_LE.get(bytes, lastStart);
        if (bias != 0) {
            word = addBytesCarryFree(word, biasPattern);
        }
        long mask = lessThanSignedCarryFree(word, unsignedLimit);
        if (except) {
            mask = (~mask) & HI_BITS_MASK;
        }
        return mask != 0 ? lastStart + (numberOfTrailingZeros(mask) >>> 3) : -1;
    }

    private int swarRangeZeroPlus2Fast(byte[] bytes, int pos, int end)
    {
        int lastStart = end - Long.BYTES;
        for (; pos < lastStart; pos += Long.BYTES) {
            long word = (long) LONG_LE.get(bytes, pos);
            long stop = (word | (word - thresholdPattern) | ((word ^ p0) - ONES_MASK) | ((word ^ p1) - ONES_MASK)) & HI_BITS_MASK;
            if (stop != 0) {
                return pos + (numberOfTrailingZeros(stop) >>> 3);
            }
        }
        long word = (long) LONG_LE.get(bytes, lastStart);
        long stop = (word | (word - thresholdPattern) | ((word ^ p0) - ONES_MASK) | ((word ^ p1) - ONES_MASK)) & HI_BITS_MASK;
        return stop != 0 ? lastStart + (numberOfTrailingZeros(stop) >>> 3) : -1;
    }

    private static boolean bitmapContains(long w0, long w1, long w2, long w3, byte value)
    {
        int unsigned = value & 0xFF;
        long word = switch (unsigned >>> 6) {
            case 0 -> w0;
            case 1 -> w1;
            case 2 -> w2;
            default -> w3;
        };
        return ((word >>> unsigned) & 1L) != 0;
    }

    private static long repeat(byte value)
    {
        return (value & 0xFFL) * ONES_MASK;
    }

    private static long matchByte(long word, long pattern)
    {
        long xor = word ^ pattern;
        return (xor - ONES_MASK) & ~xor & HI_BITS_MASK;
    }

    private static long matchByteCarryFree(long word, long pattern)
    {
        long xor = word ^ pattern;
        return ~(((xor & LO_BITS_MASK) + LO_BITS_MASK) | xor) & HI_BITS_MASK;
    }

    private static long addBytesCarryFree(long a, long b)
    {
        return ((a & LO_BITS_MASK) + (b & LO_BITS_MASK)) ^ ((a ^ b) & HI_BITS_MASK);
    }

    private static long lessThanSignedCarryFree(long word, long unsignedLimit)
    {
        long u = word ^ HI_BITS_MASK;
        long hiU = u & HI_BITS_MASK;
        long hiT = unsignedLimit & HI_BITS_MASK;
        long loGe = ((u & LO_BITS_MASK) | HI_BITS_MASK) - (unsignedLimit & LO_BITS_MASK);
        return ((~hiU & hiT) | (~(hiU ^ hiT) & ~loGe)) & HI_BITS_MASK;
    }

    // ---- Construction-time bitmap compiler ----

    private record Plan(
            int cost,
            int kind,
            byte bias,
            byte threshold,
            byte b0,
            byte b1,
            byte b2,
            byte b3,
            byte[] lut0,
            byte[] lut1) {}

    private static ByteSet compile(long w0, long w1, long w2, long w3)
    {
        if (w0 == 0 && w1 == 0 && w2 == 0 && w3 == 0) {
            return EMPTY;
        }
        if (w0 == -1L && w1 == -1L && w2 == -1L && w3 == -1L) {
            return ALL;
        }

        boolean preferAny4 = HAS_VECTOR_API && ByteSetVector.preferAny4OverUniqueLowNibble();
        Plan direct = analyze(w0, w1, w2, w3, preferAny4);
        Plan inverted = analyze(~w0, ~w1, ~w2, ~w3, preferAny4);

        boolean useInverted = inverted.cost < direct.cost;
        Plan chosen = useInverted ? inverted : direct;

        return new ByteSet(
                chosen.kind,
                useInverted,
                w0,
                w1,
                w2,
                w3,
                chosen.bias,
                chosen.threshold,
                chosen.b0,
                chosen.b1,
                chosen.b2,
                chosen.b3,
                chosen.lut0,
                chosen.lut1);
    }

    private static Plan analyze(long w0, long w1, long w2, long w3, boolean preferAny4)
    {
        int count = Long.bitCount(w0) + Long.bitCount(w1) + Long.bitCount(w2) + Long.bitCount(w3);

        if (count == 1) {
            byte[] vals = extractBytes(w0, w1, w2, w3, 1);
            return new Plan(COST_SINGLE, KIND_SINGLE, (byte) 0, (byte) 0, vals[0], (byte) 0, (byte) 0, (byte) 0, null, null);
        }

        // Find longest cyclic run of set bits in [0..255]
        int bestStart = 0;
        int bestLen = 0;
        int runStart = 0;
        int runLen = 0;
        for (int i = 0; i < 512; i++) {
            int b = i & 0xFF;
            if (hasBit(w0, w1, w2, w3, b)) {
                if (runLen == 0) {
                    runStart = b;
                }
                runLen++;
                if (runLen > bestLen && runLen <= 255) {
                    bestLen = runLen;
                    bestStart = runStart;
                }
            }
            else {
                runLen = 0;
            }
        }

        int extra = count - bestLen;
        byte bias = (byte) ((128 - bestStart) & 0xFF);
        byte threshold = (byte) (bestLen - 128);

        if (extra == 0) {
            return new Plan(COST_RANGE, KIND_RANGE, bias, threshold, (byte) 0, (byte) 0, (byte) 0, (byte) 0, null, null);
        }

        if (count == 2) {
            byte[] vals = extractBytes(w0, w1, w2, w3, 2);
            return new Plan(COST_ANY2, KIND_ANY2, (byte) 0, (byte) 0, vals[0], vals[1], (byte) 0, (byte) 0, null, null);
        }

        // Check the zero-bias run starting at 0x80 directly, even if an adjacent extra byte
        // (such as 0x7F in [0x00-0x1F, 0x22, 0x7F-0xFF]) causes the longest run to start earlier.
        int zeroRunLen = 0;
        while (zeroRunLen < 255 && hasBit(w0, w1, w2, w3, (0x80 + zeroRunLen) & 0xFF)) {
            zeroRunLen++;
        }
        int zeroExtra = count - zeroRunLen;
        if (zeroRunLen >= 2 && zeroExtra >= 1 && zeroExtra <= 2) {
            byte[] extras = extractOutsideRange(w0, w1, w2, w3, 0x80, zeroRunLen, zeroExtra);
            byte e0 = extras[0];
            byte e1 = zeroExtra == 2 ? extras[1] : e0;
            return new Plan(COST_RANGE_ZERO_PLUS2, KIND_RANGE_ZERO_PLUS2, (byte) 0, (byte) (zeroRunLen - 128), e0, e1, (byte) 0, (byte) 0, null, null);
        }

        // When lookup species is narrower than comparison species, full-width comparisons take the table lookup's rank
        if (preferAny4 && count <= 4) {
            byte[] vals = extractBytes(w0, w1, w2, w3, count);
            byte v3 = count == 4 ? vals[3] : vals[2];
            return new Plan(COST_ANY4_WIDE, KIND_ANY4, (byte) 0, (byte) 0, vals[0], vals[1], vals[2], v3, null, null);
        }

        if (count <= 16) {
            byte[] uniqueLut = tryBuildUniqueLowNibble(w0, w1, w2, w3);
            if (uniqueLut != null) {
                return new Plan(COST_UNIQUE_LOW_NIBBLE, KIND_UNIQUE_LOW_NIBBLE, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, uniqueLut, null);
            }
        }

        if (count <= 4) {
            byte[] vals = extractBytes(w0, w1, w2, w3, count);
            byte v3 = count == 4 ? vals[3] : vals[2];
            return new Plan(COST_ANY4, KIND_ANY4, (byte) 0, (byte) 0, vals[0], vals[1], vals[2], v3, null, null);
        }

        byte[][] shufti = tryBuildShufti(w0, w1, w2, w3);
        if (shufti != null) {
            return new Plan(COST_SHUFTI, KIND_SHUFTI, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, shufti[0], shufti[1]);
        }

        byte[][] universal = buildUniversalBitmaps(w0, w1, w2, w3);
        return new Plan(COST_UNIVERSAL, KIND_UNIVERSAL, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, (byte) 0, universal[0], universal[1]);
    }

    private static byte[] tryBuildUniqueLowNibble(long w0, long w1, long w2, long w3)
    {
        byte[] lut = new byte[16];
        int seen = 0;
        for (int b = 0; b < 256; b++) {
            if (!hasBit(w0, w1, w2, w3, b)) {
                continue;
            }
            int lo = b & 0xF;
            int bit = 1 << lo;
            if ((seen & bit) != 0) {
                return null;
            }
            seen |= bit;
            lut[lo] = (byte) b;
        }
        // Prevent false match for byte 0x00 when no element has low nibble 0
        if ((seen & 1) == 0) {
            lut[0] = 1;
        }
        return lut;
    }

    private static byte[][] tryBuildShufti(long w0, long w1, long w2, long w3)
    {
        byte[][] byRows = tryCompressShufti(w0, w1, w2, w3, false);
        if (byRows != null) {
            return byRows;
        }
        return tryCompressShufti(w0, w1, w2, w3, true);
    }

    private static byte[][] tryCompressShufti(long w0, long w1, long w2, long w3, boolean transpose)
    {
        int[] distinct = new int[8];
        int groupCount = 0;
        byte[] primary = new byte[16];
        for (int a = 0; a < 16; a++) {
            int mask = 0;
            for (int b = 0; b < 16; b++) {
                int byteVal = transpose ? ((b << 4) | a) : ((a << 4) | b);
                if (hasBit(w0, w1, w2, w3, byteVal)) {
                    mask |= 1 << b;
                }
            }
            if (mask == 0) {
                continue;
            }
            int idx = -1;
            for (int j = 0; j < groupCount; j++) {
                if (distinct[j] == mask) {
                    idx = j;
                    break;
                }
            }
            if (idx < 0) {
                if (groupCount == 8) {
                    return null;
                }
                idx = groupCount;
                distinct[groupCount++] = mask;
            }
            primary[a] = (byte) (1 << idx);
        }

        byte[] secondary = new byte[16];
        for (int j = 0; j < groupCount; j++) {
            int mask = distinct[j];
            byte bit = (byte) (1 << j);
            for (int b = 0; b < 16; b++) {
                if ((mask & (1 << b)) != 0) {
                    secondary[b] |= bit;
                }
            }
        }
        return transpose ? new byte[][] {primary, secondary} : new byte[][] {secondary, primary};
    }

    private static byte[][] buildUniversalBitmaps(long w0, long w1, long w2, long w3)
    {
        byte[] bmLo = new byte[16];
        byte[] bmHi = new byte[16];
        for (int b = 0; b < 256; b++) {
            if (!hasBit(w0, w1, w2, w3, b)) {
                continue;
            }
            int lo = b & 0xF;
            int hi = b >>> 4;
            if (hi < 8) {
                bmLo[lo] |= (byte) (1 << hi);
            }
            else {
                bmHi[lo] |= (byte) (1 << (hi - 8));
            }
        }
        return new byte[][] {bmLo, bmHi};
    }

    private static boolean hasBit(long w0, long w1, long w2, long w3, int unsigned)
    {
        long word = switch (unsigned >>> 6) {
            case 0 -> w0;
            case 1 -> w1;
            case 2 -> w2;
            default -> w3;
        };
        return ((word >>> unsigned) & 1L) != 0;
    }

    private static byte[] extractBytes(long w0, long w1, long w2, long w3, int count)
    {
        byte[] out = new byte[count];
        int idx = 0;
        for (int b = 0; b < 256; b++) {
            if (hasBit(w0, w1, w2, w3, b)) {
                out[idx++] = (byte) b;
            }
        }
        return out;
    }

    private static byte[] extractOutsideRange(long w0, long w1, long w2, long w3, int rangeStart, int rangeLen, int count)
    {
        byte[] out = new byte[count];
        int idx = 0;
        for (int b = 0; b < 256; b++) {
            if (!hasBit(w0, w1, w2, w3, b)) {
                continue;
            }
            if (((b - rangeStart) & 0xFF) >= rangeLen) {
                out[idx++] = (byte) b;
            }
        }
        return out;
    }

    private static void checkByteRange(int value)
    {
        if ((value >> Byte.SIZE) != 0) {
            throw new IllegalArgumentException("byte value out of range: " + value);
        }
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ByteSet other)) {
            return false;
        }
        return w0 == other.w0 && w1 == other.w1 && w2 == other.w2 && w3 == other.w3;
    }

    @Override
    public int hashCode()
    {
        int result = Long.hashCode(w0);
        result = 31 * result + Long.hashCode(w1);
        result = 31 * result + Long.hashCode(w2);
        result = 31 * result + Long.hashCode(w3);
        return result;
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder();
        sb.append('[');
        boolean first = true;
        int i = 0;
        while (i < 256) {
            if (!hasBit(w0, w1, w2, w3, i)) {
                i++;
                continue;
            }
            int start = i;
            while (i + 1 < 256 && hasBit(w0, w1, w2, w3, i + 1)) {
                i++;
            }
            if (!first) {
                sb.append(", ");
            }
            first = false;
            appendHexByte(sb, start);
            if (i > start) {
                sb.append('-');
                appendHexByte(sb, i);
            }
            i++;
        }
        sb.append(']');
        return sb.toString();
    }

    private static void appendHexByte(StringBuilder sb, int value)
    {
        sb.append("0x");
        sb.append(Character.forDigit((value >>> 4) & 0xF, 16));
        sb.append(Character.forDigit(value & 0xF, 16));
    }

    /**
     * Mutable builder for creating immutable {@link ByteSet} instances.
     */
    public static final class Builder
    {
        private long w0;
        private long w1;
        private long w2;
        private long w3;

        private Builder() {}

        /**
         * Adds a single byte value.
         */
        public Builder add(byte value)
        {
            setBit(value & 0xFF);
            return this;
        }

        /**
         * Adds a single unsigned byte value in {@code [0, 255]}.
         * Note that a {@code char} argument widens to {@code int} and adds the raw code-unit
         * value rather than its UTF-8 encoding (for example, {@code add('é')} adds byte {@code 0xE9}).
         *
         * @throws IllegalArgumentException if {@code value} is outside {@code [0, 255]}
         */
        public Builder add(int value)
        {
            checkByteRange(value);
            setBit(value);
            return this;
        }

        /**
         * Adds all byte values in {@code values}.
         */
        public Builder addAll(byte... values)
        {
            requireNonNull(values, "values is null");
            for (byte value : values) {
                setBit(value & 0xFF);
            }
            return this;
        }

        /**
         * Adds all byte values contained in {@code other}.
         */
        public Builder addAll(ByteSet other)
        {
            requireNonNull(other, "other is null");
            w0 |= other.w0;
            w1 |= other.w1;
            w2 |= other.w2;
            w3 |= other.w3;
            return this;
        }

        /**
         * Adds all ASCII characters (code units in {@code [0, 127]}) from {@code ascii}.
         * If any character is non-ASCII, this builder is left unchanged.
         *
         * @throws IllegalArgumentException if any character in {@code ascii} is greater than {@code 0x7F}
         */
        public Builder addAscii(String ascii)
        {
            requireNonNull(ascii, "ascii is null");
            long a0 = 0;
            long a1 = 0;
            for (int i = 0; i < ascii.length(); i++) {
                char c = ascii.charAt(i);
                if (c > 0x7F) {
                    throw new IllegalArgumentException("Non-ASCII character: " + (int) c);
                }
                if (c < 64) {
                    a0 |= 1L << c;
                }
                else {
                    a1 |= 1L << c;
                }
            }
            w0 |= a0;
            w1 |= a1;
            return this;
        }

        /**
         * Adds all unsigned byte values in the inclusive range {@code [minInclusive, maxInclusive]}.
         *
         * @throws IllegalArgumentException if either bound is outside {@code [0, 255]} or {@code minInclusive > maxInclusive}
         */
        public Builder addRange(int minInclusive, int maxInclusive)
        {
            checkByteRange(minInclusive);
            checkByteRange(maxInclusive);
            if (minInclusive > maxInclusive) {
                throw new IllegalArgumentException("minInclusive (" + minInclusive + ") > maxInclusive (" + maxInclusive + ")");
            }
            for (int b = minInclusive; b <= maxInclusive; b++) {
                setBit(b);
            }
            return this;
        }

        /**
         * Removes a single byte value.
         */
        public Builder remove(byte value)
        {
            clearBit(value & 0xFF);
            return this;
        }

        /**
         * Removes a single unsigned byte value in {@code [0, 255]}.
         *
         * @throws IllegalArgumentException if {@code value} is outside {@code [0, 255]}
         */
        public Builder remove(int value)
        {
            checkByteRange(value);
            clearBit(value);
            return this;
        }

        /**
         * Removes all unsigned byte values in the inclusive range {@code [minInclusive, maxInclusive]}.
         *
         * @throws IllegalArgumentException if either bound is outside {@code [0, 255]} or {@code minInclusive > maxInclusive}
         */
        public Builder removeRange(int minInclusive, int maxInclusive)
        {
            checkByteRange(minInclusive);
            checkByteRange(maxInclusive);
            if (minInclusive > maxInclusive) {
                throw new IllegalArgumentException("minInclusive (" + minInclusive + ") > maxInclusive (" + maxInclusive + ")");
            }
            for (int b = minInclusive; b <= maxInclusive; b++) {
                clearBit(b);
            }
            return this;
        }

        /**
         * Removes all byte values contained in {@code other}.
         */
        public Builder removeAll(ByteSet other)
        {
            requireNonNull(other, "other is null");
            w0 &= ~other.w0;
            w1 &= ~other.w1;
            w2 &= ~other.w2;
            w3 &= ~other.w3;
            return this;
        }

        /**
         * Inverts the membership of every byte value in this builder.
         */
        public Builder complement()
        {
            w0 = ~w0;
            w1 = ~w1;
            w2 = ~w2;
            w3 = ~w3;
            return this;
        }

        /**
         * Builds an immutable, precompiled {@link ByteSet}.
         */
        public ByteSet build()
        {
            return compile(w0, w1, w2, w3);
        }

        private void setBit(int unsigned)
        {
            long bit = 1L << unsigned;
            switch (unsigned >>> 6) {
                case 0 -> w0 |= bit;
                case 1 -> w1 |= bit;
                case 2 -> w2 |= bit;
                default -> w3 |= bit;
            }
        }

        private void clearBit(int unsigned)
        {
            long bit = ~(1L << unsigned);
            switch (unsigned >>> 6) {
                case 0 -> w0 &= bit;
                case 1 -> w1 &= bit;
                case 2 -> w2 &= bit;
                default -> w3 &= bit;
            }
        }
    }
}
