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

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorSpecies;

import static io.airlift.slice.ByteSet.KIND_ANY2;
import static io.airlift.slice.ByteSet.KIND_ANY4;
import static io.airlift.slice.ByteSet.KIND_RANGE;
import static io.airlift.slice.ByteSet.KIND_RANGE_ZERO_PLUS2;
import static io.airlift.slice.ByteSet.KIND_SHUFTI;
import static io.airlift.slice.ByteSet.KIND_SINGLE;
import static io.airlift.slice.ByteSet.KIND_UNIQUE_LOW_NIBBLE;
import static io.airlift.slice.ByteSet.KIND_UNIVERSAL;
import static jdk.incubator.vector.VectorOperators.EQ;
import static jdk.incubator.vector.VectorOperators.IS_NEGATIVE;
import static jdk.incubator.vector.VectorOperators.LSHR;
import static jdk.incubator.vector.VectorOperators.LT;
import static jdk.incubator.vector.VectorOperators.NE;
import static jdk.incubator.vector.VectorOperators.SUSUB;
import static jdk.incubator.vector.VectorOperators.UMIN;
import static jdk.incubator.vector.VectorOperators.XOR;

/**
 * Vectorized search kernels for {@link ByteSet}. Kept in a separate package-private class
 * so that {@link ByteSet} works without the {@code jdk.incubator.vector} module.
 */
final class ByteSetVector
{
    static final VectorSpecies<Byte> SPECIES = ByteVector.SPECIES_PREFERRED.length() >= 16
            ? (ByteVector.SPECIES_PREFERRED.length() <= 64 ? ByteVector.SPECIES_PREFERRED : ByteVector.SPECIES_512)
            : ByteVector.SPECIES_128;
    private static final int LENGTH = SPECIES.length();
    private static final int UNROLLED_LENGTH = 4 * LENGTH;

    // Always use 128-bit vectors for ByteVector.selectFrom lookups: on AVX2 (256-bit) and on
    // non-VBMI AVX-512 CPUs (Skylake-SP / Cascade Lake), wider selectFrom is emulated with
    // multi-instruction cross-lane shuffles and blends, whereas SPECIES_128 lowers directly to
    // single-instruction vpshufb (x86) or tbl (ARM64 NEON).
    private static final VectorSpecies<Byte> LOOKUP_SPECIES = ByteVector.SPECIES_128;
    private static final int LOOKUP_LENGTH = 16;
    private static final int LOOKUP_UNROLLED_4 = 4 * LOOKUP_LENGTH;
    private static final int LOOKUP_UNROLLED_2 = 2 * LOOKUP_LENGTH;

    // On ARM64 SVE2 (e.g. Neoverse-V2 / Graviton4), SVE predicate comparisons and predicate ORs
    // execute on a single predicate pipe while byte-lane vector ALU ops (eor, umin, smax, uqsub, orr)
    // run across all vector pipelines. Combining lanes in vector registers and emitting one compare
    // per 4-vector unrolled iteration avoids predicate-pipe serialization while staying fast on NEON.
    // On x86, byte-lane LSHR is emulated by widening to 16-bit lanes and packing back; shifting
    // 16-bit lanes and masking with 0x0F compiles to two instructions. ARM64 has native byte ushr.
    private static final boolean IS_AARCH64 = System.getProperty("os.arch", "").equals("aarch64");
    private static final boolean USE_SHORT_HIGH_NIBBLE_SHIFT = !IS_AARCH64;
    private static final boolean USE_RANGE_ZERO_PLUS2_PROBE = IS_AARCH64 && LENGTH == 16;
    private static final int RANGE_ZERO_PLUS2_PROBE_LENGTH = 128;

    private static final byte[] BIT_MASK_16 = {
            1, 2, 4, 8, 16, 32, 64, (byte) 0x80,
            1, 2, 4, 8, 16, 32, 64, (byte) 0x80
    };

    private ByteSetVector() {}

    static boolean preferAny4OverUniqueLowNibble()
    {
        return LENGTH > LOOKUP_LENGTH;
    }

    /**
     * Caller guarantees {@code end - start >= 16} and {@code set.kind} is not EMPTY/ALL.
     */
    static int indexOf(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        return switch (set.kind) {
            case KIND_SINGLE -> indexOfSingle(set, bytes, start, end, except);
            case KIND_ANY2 -> indexOfAny2(set, bytes, start, end, except);
            case KIND_ANY4 -> indexOfAny4(set, bytes, start, end, except);
            case KIND_RANGE -> indexOfRange(set, bytes, start, end, except);
            case KIND_RANGE_ZERO_PLUS2 -> indexOfRangeZeroPlus2(set, bytes, start, end, except);
            case KIND_UNIQUE_LOW_NIBBLE -> indexOfUniqueLowNibble(set, bytes, start, end, except);
            case KIND_SHUFTI -> indexOfShufti(set, bytes, start, end, except);
            case KIND_UNIVERSAL -> indexOfUniversal(set, bytes, start, end, except);
            default -> throw new AssertionError();
        };
    }

    // ---- 1. Single byte ----

    private static int indexOfSingle(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte b0 = set.b0;
        if (end - start < LENGTH) {
            return shortSingle(bytes, start, end, b0, except);
        }
        VectorMask<Byte> first = ByteVector.fromArray(SPECIES, bytes, start).compare(EQ, b0);
        if (hasHit(first, except)) {
            return start + firstHit(first, except);
        }
        return loopSingle(bytes, start + LENGTH, end, b0, except);
    }

    private static int loopSingle(byte[] bytes, int pos, int end, byte b0, boolean except)
    {
        ByteVector v0 = ByteVector.broadcast(SPECIES, b0);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            if (IS_AARCH64) {
                ByteVector d0 = ByteVector.fromArray(SPECIES, bytes, pos).lanewise(XOR, v0);
                ByteVector d1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH).lanewise(XOR, v0);
                ByteVector d2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH).lanewise(XOR, v0);
                ByteVector d3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH).lanewise(XOR, v0);
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (hit) {
                    VectorMask<Byte> m0 = d0.compare(EQ, (byte) 0);
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    VectorMask<Byte> m1 = d1.compare(EQ, (byte) 0);
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    VectorMask<Byte> m2 = d2.compare(EQ, (byte) 0);
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(d3.compare(EQ, (byte) 0), except);
                }
            }
            else {
                VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, pos).compare(EQ, v0);
                VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH).compare(EQ, v0);
                VectorMask<Byte> m2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH).compare(EQ, v0);
                VectorMask<Byte> m3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH).compare(EQ, v0);
                if (hasHitFour(m0, m1, m2, m3, except)) {
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(m3, except);
                }
            }
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, pos).compare(EQ, v0);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, singleLimit).compare(EQ, v0);
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static int shortSingle(byte[] bytes, int start, int end, byte b0, boolean except)
    {
        int limit16 = end - 16;
        for (int pos = start; pos < limit16; pos += 16) {
            VectorMask<Byte> m = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, pos).compare(EQ, b0);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        VectorMask<Byte> m = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, limit16).compare(EQ, b0);
        return hasHit(m, except) ? limit16 + firstHit(m, except) : -1;
    }

    // ---- 2. Any2 ----

    private static int indexOfAny2(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte b0 = set.b0;
        byte b1 = set.b1;
        if (end - start < LENGTH) {
            return shortAny2(bytes, start, end, b0, b1, except);
        }
        ByteVector vf = ByteVector.fromArray(SPECIES, bytes, start);
        VectorMask<Byte> mf = vf.compare(EQ, b0).or(vf.compare(EQ, b1));
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return loopAny2(bytes, start + LENGTH, end, b0, b1, except);
    }

    private static int loopAny2(byte[] bytes, int pos, int end, byte b0, byte b1, boolean except)
    {
        ByteVector v0 = ByteVector.broadcast(SPECIES, b0);
        ByteVector v1 = ByteVector.broadcast(SPECIES, b1);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            ByteVector x0 = ByteVector.fromArray(SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH);
            ByteVector x2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH);
            ByteVector x3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH);
            if (IS_AARCH64) {
                ByteVector d0 = x0.lanewise(XOR, v0).lanewise(UMIN, x0.lanewise(XOR, v1));
                ByteVector d1 = x1.lanewise(XOR, v0).lanewise(UMIN, x1.lanewise(XOR, v1));
                ByteVector d2 = x2.lanewise(XOR, v0).lanewise(UMIN, x2.lanewise(XOR, v1));
                ByteVector d3 = x3.lanewise(XOR, v0).lanewise(UMIN, x3.lanewise(XOR, v1));
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (hit) {
                    VectorMask<Byte> m0 = d0.compare(EQ, (byte) 0);
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    VectorMask<Byte> m1 = d1.compare(EQ, (byte) 0);
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    VectorMask<Byte> m2 = d2.compare(EQ, (byte) 0);
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(d3.compare(EQ, (byte) 0), except);
                }
            }
            else {
                VectorMask<Byte> m0 = x0.compare(EQ, v0).or(x0.compare(EQ, v1));
                VectorMask<Byte> m1 = x1.compare(EQ, v0).or(x1.compare(EQ, v1));
                VectorMask<Byte> m2 = x2.compare(EQ, v0).or(x2.compare(EQ, v1));
                VectorMask<Byte> m3 = x3.compare(EQ, v0).or(x3.compare(EQ, v1));
                if (hasHitFour(m0, m1, m2, m3, except)) {
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(m3, except);
                }
            }
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            ByteVector x = ByteVector.fromArray(SPECIES, bytes, pos);
            VectorMask<Byte> m = x.compare(EQ, v0).or(x.compare(EQ, v1));
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = x.compare(EQ, v0).or(x.compare(EQ, v1));
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static int shortAny2(byte[] bytes, int start, int end, byte b0, byte b1, boolean except)
    {
        int limit16 = end - 16;
        for (int pos = start; pos < limit16; pos += 16) {
            ByteVector v = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, pos);
            VectorMask<Byte> m = v.compare(EQ, b0).or(v.compare(EQ, b1));
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        ByteVector v = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, limit16);
        VectorMask<Byte> m = v.compare(EQ, b0).or(v.compare(EQ, b1));
        return hasHit(m, except) ? limit16 + firstHit(m, except) : -1;
    }

    // ---- 3. Any4 (3..4 bytes; b3 == b2 when count == 3) ----

    private static int indexOfAny4(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte b0 = set.b0;
        byte b1 = set.b1;
        byte b2 = set.b2;
        byte b3 = set.b3;
        if (end - start < LENGTH) {
            return shortAny4(bytes, start, end, b0, b1, b2, b3, except);
        }
        ByteVector vf = ByteVector.fromArray(SPECIES, bytes, start);
        VectorMask<Byte> mf = vf.compare(EQ, b0).or(vf.compare(EQ, b1)).or(vf.compare(EQ, b2).or(vf.compare(EQ, b3)));
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return loopAny4(bytes, start + LENGTH, end, b0, b1, b2, b3, except);
    }

    private static int loopAny4(byte[] bytes, int pos, int end, byte b0, byte b1, byte b2, byte b3, boolean except)
    {
        ByteVector v0 = ByteVector.broadcast(SPECIES, b0);
        ByteVector v1 = ByteVector.broadcast(SPECIES, b1);
        ByteVector v2 = ByteVector.broadcast(SPECIES, b2);
        ByteVector v3 = ByteVector.broadcast(SPECIES, b3);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            ByteVector x0 = ByteVector.fromArray(SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH);
            ByteVector x2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH);
            ByteVector x3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH);
            if (IS_AARCH64) {
                ByteVector d0 = x0.lanewise(XOR, v0).lanewise(UMIN, x0.lanewise(XOR, v1))
                        .lanewise(UMIN, x0.lanewise(XOR, v2).lanewise(UMIN, x0.lanewise(XOR, v3)));
                ByteVector d1 = x1.lanewise(XOR, v0).lanewise(UMIN, x1.lanewise(XOR, v1))
                        .lanewise(UMIN, x1.lanewise(XOR, v2).lanewise(UMIN, x1.lanewise(XOR, v3)));
                ByteVector d2 = x2.lanewise(XOR, v0).lanewise(UMIN, x2.lanewise(XOR, v1))
                        .lanewise(UMIN, x2.lanewise(XOR, v2).lanewise(UMIN, x2.lanewise(XOR, v3)));
                ByteVector d3 = x3.lanewise(XOR, v0).lanewise(UMIN, x3.lanewise(XOR, v1))
                        .lanewise(UMIN, x3.lanewise(XOR, v2).lanewise(UMIN, x3.lanewise(XOR, v3)));
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (hit) {
                    VectorMask<Byte> m0 = d0.compare(EQ, (byte) 0);
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    VectorMask<Byte> m1 = d1.compare(EQ, (byte) 0);
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    VectorMask<Byte> m2 = d2.compare(EQ, (byte) 0);
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(d3.compare(EQ, (byte) 0), except);
                }
            }
            else {
                VectorMask<Byte> m0 = x0.compare(EQ, v0).or(x0.compare(EQ, v1)).or(x0.compare(EQ, v2).or(x0.compare(EQ, v3)));
                VectorMask<Byte> m1 = x1.compare(EQ, v0).or(x1.compare(EQ, v1)).or(x1.compare(EQ, v2).or(x1.compare(EQ, v3)));
                VectorMask<Byte> m2 = x2.compare(EQ, v0).or(x2.compare(EQ, v1)).or(x2.compare(EQ, v2).or(x2.compare(EQ, v3)));
                VectorMask<Byte> m3 = x3.compare(EQ, v0).or(x3.compare(EQ, v1)).or(x3.compare(EQ, v2).or(x3.compare(EQ, v3)));
                if (hasHitFour(m0, m1, m2, m3, except)) {
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(m3, except);
                }
            }
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            ByteVector x = ByteVector.fromArray(SPECIES, bytes, pos);
            VectorMask<Byte> m = x.compare(EQ, v0).or(x.compare(EQ, v1)).or(x.compare(EQ, v2).or(x.compare(EQ, v3)));
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = x.compare(EQ, v0).or(x.compare(EQ, v1)).or(x.compare(EQ, v2).or(x.compare(EQ, v3)));
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static int shortAny4(byte[] bytes, int start, int end, byte b0, byte b1, byte b2, byte b3, boolean except)
    {
        int limit16 = end - 16;
        for (int pos = start; pos < limit16; pos += 16) {
            ByteVector v = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, pos);
            VectorMask<Byte> m = v.compare(EQ, b0).or(v.compare(EQ, b1)).or(v.compare(EQ, b2).or(v.compare(EQ, b3)));
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        ByteVector v = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, limit16);
        VectorMask<Byte> m = v.compare(EQ, b0).or(v.compare(EQ, b1)).or(v.compare(EQ, b2).or(v.compare(EQ, b3)));
        return hasHit(m, except) ? limit16 + firstHit(m, except) : -1;
    }

    // ---- 4. Cyclic range ((x + bias) < threshold) ----

    private static int indexOfRange(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte bias = set.bias;
        byte threshold = set.threshold;
        if (end - start < LENGTH) {
            return shortRange(bytes, start, end, bias, threshold, except);
        }
        VectorMask<Byte> mf = ByteVector.fromArray(SPECIES, bytes, start).add(bias).compare(LT, threshold);
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return loopRange(bytes, start + LENGTH, end, bias, threshold, except);
    }

    private static int loopRange(byte[] bytes, int pos, int end, byte bias, byte threshold, boolean except)
    {
        ByteVector vBias = ByteVector.broadcast(SPECIES, bias);
        ByteVector vThreshold = ByteVector.broadcast(SPECIES, threshold);
        ByteVector vShift = IS_AARCH64 ? ByteVector.broadcast(SPECIES, (byte) (bias ^ 0x80)) : null;
        ByteVector vMaxDiff = IS_AARCH64 ? ByteVector.broadcast(SPECIES, (byte) (threshold + 127)) : null;
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            if (IS_AARCH64) {
                ByteVector d0 = ByteVector.fromArray(SPECIES, bytes, pos).add(vShift).lanewise(SUSUB, vMaxDiff);
                ByteVector d1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH).add(vShift).lanewise(SUSUB, vMaxDiff);
                ByteVector d2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH).add(vShift).lanewise(SUSUB, vMaxDiff);
                ByteVector d3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH).add(vShift).lanewise(SUSUB, vMaxDiff);
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (hit) {
                    VectorMask<Byte> m0 = d0.compare(EQ, (byte) 0);
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    VectorMask<Byte> m1 = d1.compare(EQ, (byte) 0);
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    VectorMask<Byte> m2 = d2.compare(EQ, (byte) 0);
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(d3.compare(EQ, (byte) 0), except);
                }
            }
            else {
                VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, pos).add(vBias).compare(LT, vThreshold);
                VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH).add(vBias).compare(LT, vThreshold);
                VectorMask<Byte> m2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH).add(vBias).compare(LT, vThreshold);
                VectorMask<Byte> m3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH).add(vBias).compare(LT, vThreshold);
                if (hasHitFour(m0, m1, m2, m3, except)) {
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    if (hasHit(m1, except)) {
                        return pos + LENGTH + firstHit(m1, except);
                    }
                    if (hasHit(m2, except)) {
                        return pos + 2 * LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LENGTH + firstHit(m3, except);
                }
            }
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, pos).add(vBias).compare(LT, vThreshold);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, singleLimit).add(vBias).compare(LT, vThreshold);
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static int shortRange(byte[] bytes, int start, int end, byte bias, byte threshold, boolean except)
    {
        int limit16 = end - 16;
        for (int pos = start; pos < limit16; pos += 16) {
            VectorMask<Byte> m = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, pos).add(bias).compare(LT, threshold);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        VectorMask<Byte> m = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, limit16).add(bias).compare(LT, threshold);
        return hasHit(m, except) ? limit16 + firstHit(m, except) : -1;
    }

    // ---- 5. Zero-bias cyclic range + 1..2 discrete bytes (x < threshold || x == b0 || x == b1) ----

    private static int indexOfRangeZeroPlus2(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte threshold = set.threshold;
        byte b0 = set.b0;
        byte b1 = set.b1;
        // A short token can have a long search window. On 128-bit ARM, probe the first 128 bytes
        // one vector at a time. Other 128-bit targets use the short loop only for up to four vectors.
        if (end - start < LENGTH || USE_RANGE_ZERO_PLUS2_PROBE || (LENGTH == 16 && end - start <= UNROLLED_LENGTH)) {
            return shortRangeZeroPlus2(bytes, start, end, threshold, b0, b1, except);
        }
        ByteVector vf = ByteVector.fromArray(SPECIES, bytes, start);
        VectorMask<Byte> mf = vf.compare(LT, threshold).or(vf.compare(EQ, b0)).or(vf.compare(EQ, b1));
        // C2 can allocate a mask when it fails to inline a helper that takes the mask as an argument.
        VectorMask<Byte> hits = except ? mf.not() : mf;
        if (hits.anyTrue()) {
            return start + hits.firstTrue();
        }
        return loopRangeZeroPlus2(bytes, start + LENGTH, end, threshold, b0, b1, except);
    }

    private static int loopRangeZeroPlus2(byte[] bytes, int pos, int end, byte threshold, byte b0, byte b1, boolean except)
    {
        ByteVector vThreshold = ByteVector.broadcast(SPECIES, threshold);
        ByteVector vLast = IS_AARCH64 ? ByteVector.broadcast(SPECIES, (byte) (threshold - 1)) : null;
        ByteVector v0 = ByteVector.broadcast(SPECIES, b0);
        ByteVector v1 = ByteVector.broadcast(SPECIES, b1);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            ByteVector x0 = ByteVector.fromArray(SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH);
            ByteVector x2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH);
            ByteVector x3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH);
            VectorMask<Byte> m0;
            VectorMask<Byte> m1;
            VectorMask<Byte> m2;
            VectorMask<Byte> m3;
            if (IS_AARCH64) {
                ByteVector d0 = x0.max(vLast).lanewise(XOR, vLast).lanewise(UMIN, x0.lanewise(XOR, v0)).lanewise(UMIN, x0.lanewise(XOR, v1));
                ByteVector d1 = x1.max(vLast).lanewise(XOR, vLast).lanewise(UMIN, x1.lanewise(XOR, v0)).lanewise(UMIN, x1.lanewise(XOR, v1));
                ByteVector d2 = x2.max(vLast).lanewise(XOR, vLast).lanewise(UMIN, x2.lanewise(XOR, v0)).lanewise(UMIN, x2.lanewise(XOR, v1));
                ByteVector d3 = x3.max(vLast).lanewise(XOR, vLast).lanewise(UMIN, x3.lanewise(XOR, v0)).lanewise(UMIN, x3.lanewise(XOR, v1));
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (!hit) {
                    continue;
                }
                m0 = d0.compare(EQ, (byte) 0);
                m1 = d1.compare(EQ, (byte) 0);
                m2 = d2.compare(EQ, (byte) 0);
                m3 = d3.compare(EQ, (byte) 0);
            }
            else {
                m0 = x0.compare(LT, vThreshold).or(x0.compare(EQ, v0)).or(x0.compare(EQ, v1));
                m1 = x1.compare(LT, vThreshold).or(x1.compare(EQ, v0)).or(x1.compare(EQ, v1));
                m2 = x2.compare(LT, vThreshold).or(x2.compare(EQ, v0)).or(x2.compare(EQ, v1));
                m3 = x3.compare(LT, vThreshold).or(x3.compare(EQ, v0)).or(x3.compare(EQ, v1));
                boolean hit = except
                        ? !m0.and(m1).and(m2.and(m3)).allTrue()
                        : m0.or(m1).or(m2.or(m3)).anyTrue();
                if (!hit) {
                    continue;
                }
            }
            if (except) {
                m0 = m0.not();
                m1 = m1.not();
                m2 = m2.not();
                m3 = m3.not();
            }
            if (m0.anyTrue()) {
                return pos + m0.firstTrue();
            }
            if (m1.anyTrue()) {
                return pos + LENGTH + m1.firstTrue();
            }
            if (m2.anyTrue()) {
                return pos + 2 * LENGTH + m2.firstTrue();
            }
            return pos + 3 * LENGTH + m3.firstTrue();
        }
        while (pos < end) {
            // The previous loads already ruled out matches in the overlapping bytes.
            pos = Math.min(pos, end - LENGTH);
            ByteVector x = ByteVector.fromArray(SPECIES, bytes, pos);
            VectorMask<Byte> extra;
            if (IS_AARCH64) {
                extra = x.lanewise(XOR, v0).lanewise(UMIN, x.lanewise(XOR, v1)).compare(EQ, (byte) 0);
            }
            else {
                extra = x.compare(EQ, v0).or(x.compare(EQ, v1));
            }
            VectorMask<Byte> m = x.compare(LT, vThreshold).or(extra);
            VectorMask<Byte> hits = except ? m.not() : m;
            if (hits.anyTrue()) {
                return pos + hits.firstTrue();
            }
            pos += LENGTH;
        }
        return -1;
    }

    private static int shortRangeZeroPlus2(byte[] bytes, int start, int end, byte threshold, byte b0, byte b1, boolean except)
    {
        int last = end - 16;
        int pos = start;
        while (true) {
            ByteVector v = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, pos);
            VectorMask<Byte> extra;
            if (IS_AARCH64) {
                // The unsigned minimum is zero if either byte matches. On SVE this saves a predicate comparison.
                extra = v.lanewise(XOR, b0).lanewise(UMIN, v.lanewise(XOR, b1)).compare(EQ, (byte) 0);
            }
            else {
                extra = v.compare(EQ, b0).or(v.compare(EQ, b1));
            }
            VectorMask<Byte> m = v.compare(LT, threshold).or(extra);
            VectorMask<Byte> hits = except ? m.not() : m;
            if (hits.anyTrue()) {
                return pos + hits.firstTrue();
            }
            if (pos == last) {
                return -1;
            }
            pos += 16;
            if (USE_RANGE_ZERO_PLUS2_PROBE && pos - start >= RANGE_ZERO_PLUS2_PROBE_LENGTH && end - pos >= UNROLLED_LENGTH) {
                return loopRangeZeroPlus2(bytes, pos, end, threshold, b0, b1, except);
            }
            pos = Math.min(pos, last);
        }
    }

    // ---- 6. UniqueLowNibble (x == lut[x & 0x0F]) using SPECIES_128 ----

    private static int indexOfUniqueLowNibble(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte[] lutBytes = set.lut0;
        ByteVector lut = ByteVector.fromArray(LOOKUP_SPECIES, lutBytes, 0);
        ByteVector xf = ByteVector.fromArray(LOOKUP_SPECIES, bytes, start);
        VectorMask<Byte> mf = xf.compare(EQ, xf.and((byte) 0x0F).selectFrom(lut));
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return loopUniqueLowNibble(bytes, start + LOOKUP_LENGTH, end, lutBytes, except);
    }

    private static int loopUniqueLowNibble(byte[] bytes, int pos, int end, byte[] lutBytes, boolean except)
    {
        ByteVector lut = ByteVector.fromArray(LOOKUP_SPECIES, lutBytes, 0);
        int unrolledLimit = end - LOOKUP_UNROLLED_4;
        for (; pos <= unrolledLimit; pos += LOOKUP_UNROLLED_4) {
            ByteVector x0 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + LOOKUP_LENGTH);
            ByteVector x2 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + 2 * LOOKUP_LENGTH);
            ByteVector x3 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + 3 * LOOKUP_LENGTH);
            if (IS_AARCH64) {
                ByteVector d0 = x0.lanewise(XOR, x0.and((byte) 0x0F).selectFrom(lut));
                ByteVector d1 = x1.lanewise(XOR, x1.and((byte) 0x0F).selectFrom(lut));
                ByteVector d2 = x2.lanewise(XOR, x2.and((byte) 0x0F).selectFrom(lut));
                ByteVector d3 = x3.lanewise(XOR, x3.and((byte) 0x0F).selectFrom(lut));
                boolean hit = except
                        ? d0.or(d1).or(d2.or(d3)).compare(NE, (byte) 0).anyTrue()
                        : d0.lanewise(UMIN, d1).lanewise(UMIN, d2.lanewise(UMIN, d3)).compare(EQ, (byte) 0).anyTrue();
                if (hit) {
                    VectorMask<Byte> m0 = d0.compare(EQ, (byte) 0);
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    VectorMask<Byte> m1 = d1.compare(EQ, (byte) 0);
                    if (hasHit(m1, except)) {
                        return pos + LOOKUP_LENGTH + firstHit(m1, except);
                    }
                    VectorMask<Byte> m2 = d2.compare(EQ, (byte) 0);
                    if (hasHit(m2, except)) {
                        return pos + 2 * LOOKUP_LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LOOKUP_LENGTH + firstHit(d3.compare(EQ, (byte) 0), except);
                }
            }
            else {
                VectorMask<Byte> m0 = x0.compare(EQ, x0.and((byte) 0x0F).selectFrom(lut));
                VectorMask<Byte> m1 = x1.compare(EQ, x1.and((byte) 0x0F).selectFrom(lut));
                VectorMask<Byte> m2 = x2.compare(EQ, x2.and((byte) 0x0F).selectFrom(lut));
                VectorMask<Byte> m3 = x3.compare(EQ, x3.and((byte) 0x0F).selectFrom(lut));
                if (hasHitFour(m0, m1, m2, m3, except)) {
                    if (hasHit(m0, except)) {
                        return pos + firstHit(m0, except);
                    }
                    if (hasHit(m1, except)) {
                        return pos + LOOKUP_LENGTH + firstHit(m1, except);
                    }
                    if (hasHit(m2, except)) {
                        return pos + 2 * LOOKUP_LENGTH + firstHit(m2, except);
                    }
                    return pos + 3 * LOOKUP_LENGTH + firstHit(m3, except);
                }
            }
        }
        int singleLimit = end - LOOKUP_LENGTH;
        for (; pos < singleLimit; pos += LOOKUP_LENGTH) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            VectorMask<Byte> m = x.compare(EQ, x.and((byte) 0x0F).selectFrom(lut));
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = x.compare(EQ, x.and((byte) 0x0F).selectFrom(lut));
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    // ---- 7. Shufti (two-table nibble lookup) using SPECIES_128 ----

    private static int indexOfShufti(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte[] lutLoBytes = set.lut0;
        byte[] lutHiBytes = set.lut1;
        ByteVector lutLo = ByteVector.fromArray(LOOKUP_SPECIES, lutLoBytes, 0);
        ByteVector lutHi = ByteVector.fromArray(LOOKUP_SPECIES, lutHiBytes, 0);
        ByteVector xf = ByteVector.fromArray(LOOKUP_SPECIES, bytes, start);
        VectorMask<Byte> mf = xf.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(xf).selectFrom(lutHi)).compare(NE, (byte) 0);
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return IS_AARCH64
                ? loopShufti4(bytes, start + LOOKUP_LENGTH, end, lutLoBytes, lutHiBytes, except)
                : loopShufti2(bytes, start + LOOKUP_LENGTH, end, lutLoBytes, lutHiBytes, except);
    }

    // ARM64 has native byte LSHR so 4x unrolling stays well within C2's inlining budget and
    // halves per-byte SVE predicate checks; x86 expands highNibble to 16-bit reinterpret+shift+mask
    // and needs 2x unrolling (loopShufti2) to keep C2 from boxing vectors at 0 B/op.
    private static int loopShufti4(byte[] bytes, int pos, int end, byte[] lutLoBytes, byte[] lutHiBytes, boolean except)
    {
        ByteVector lutLo = ByteVector.fromArray(LOOKUP_SPECIES, lutLoBytes, 0);
        ByteVector lutHi = ByteVector.fromArray(LOOKUP_SPECIES, lutHiBytes, 0);
        int unrolledLimit = end - LOOKUP_UNROLLED_4;
        for (; pos <= unrolledLimit; pos += LOOKUP_UNROLLED_4) {
            ByteVector x0 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + LOOKUP_LENGTH);
            ByteVector x2 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + 2 * LOOKUP_LENGTH);
            ByteVector x3 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + 3 * LOOKUP_LENGTH);
            ByteVector t0 = x0.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x0).selectFrom(lutHi));
            ByteVector t1 = x1.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x1).selectFrom(lutHi));
            ByteVector t2 = x2.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x2).selectFrom(lutHi));
            ByteVector t3 = x3.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x3).selectFrom(lutHi));
            boolean hit = except
                    ? t0.lanewise(UMIN, t1).lanewise(UMIN, t2.lanewise(UMIN, t3)).compare(EQ, (byte) 0).anyTrue()
                    : t0.or(t1).or(t2.or(t3)).compare(NE, (byte) 0).anyTrue();
            if (hit) {
                VectorMask<Byte> m0 = t0.compare(NE, (byte) 0);
                if (hasHit(m0, except)) {
                    return pos + firstHit(m0, except);
                }
                VectorMask<Byte> m1 = t1.compare(NE, (byte) 0);
                if (hasHit(m1, except)) {
                    return pos + LOOKUP_LENGTH + firstHit(m1, except);
                }
                VectorMask<Byte> m2 = t2.compare(NE, (byte) 0);
                if (hasHit(m2, except)) {
                    return pos + 2 * LOOKUP_LENGTH + firstHit(m2, except);
                }
                return pos + 3 * LOOKUP_LENGTH + firstHit(t3.compare(NE, (byte) 0), except);
            }
        }
        int singleLimit = end - LOOKUP_LENGTH;
        for (; pos < singleLimit; pos += LOOKUP_LENGTH) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            VectorMask<Byte> m = x.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x).selectFrom(lutHi)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = x.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x).selectFrom(lutHi)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static int loopShufti2(byte[] bytes, int pos, int end, byte[] lutLoBytes, byte[] lutHiBytes, boolean except)
    {
        ByteVector lutLo = ByteVector.fromArray(LOOKUP_SPECIES, lutLoBytes, 0);
        ByteVector lutHi = ByteVector.fromArray(LOOKUP_SPECIES, lutHiBytes, 0);
        int unrolledLimit = end - LOOKUP_UNROLLED_2;
        for (; pos <= unrolledLimit; pos += LOOKUP_UNROLLED_2) {
            ByteVector x0 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            ByteVector x1 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + LOOKUP_LENGTH);
            ByteVector t0 = x0.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x0).selectFrom(lutHi));
            ByteVector t1 = x1.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x1).selectFrom(lutHi));
            boolean hit = except
                    ? t0.lanewise(UMIN, t1).compare(EQ, (byte) 0).anyTrue()
                    : t0.or(t1).compare(NE, (byte) 0).anyTrue();
            if (hit) {
                VectorMask<Byte> m0 = t0.compare(NE, (byte) 0);
                return hasHit(m0, except)
                        ? pos + firstHit(m0, except)
                        : pos + LOOKUP_LENGTH + firstHit(t1.compare(NE, (byte) 0), except);
            }
        }
        int singleLimit = end - LOOKUP_LENGTH;
        if (pos < singleLimit) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            VectorMask<Byte> m = x.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x).selectFrom(lutHi)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
            pos += LOOKUP_LENGTH;
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = x.and((byte) 0x0F).selectFrom(lutLo).and(highNibble(x).selectFrom(lutHi)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    // ---- 8. Universal 256-bit bitmap lookup using SPECIES_128 ----

    private static int indexOfUniversal(ByteSet set, byte[] bytes, int start, int end, boolean except)
    {
        byte[] bmLoBytes = set.lut0;
        byte[] bmHiBytes = set.lut1;
        ByteVector bmLo = ByteVector.fromArray(LOOKUP_SPECIES, bmLoBytes, 0);
        ByteVector bmHi = ByteVector.fromArray(LOOKUP_SPECIES, bmHiBytes, 0);
        ByteVector bitMask = ByteVector.fromArray(LOOKUP_SPECIES, BIT_MASK_16, 0);
        ByteVector xf = ByteVector.fromArray(LOOKUP_SPECIES, bytes, start);
        ByteVector lof = xf.and((byte) 0x0F);
        VectorMask<Byte> mf = lof.selectFrom(bmLo).blend(lof.selectFrom(bmHi), xf.test(IS_NEGATIVE))
                .and(highNibble(xf).selectFrom(bitMask)).compare(NE, (byte) 0);
        if (hasHit(mf, except)) {
            return start + firstHit(mf, except);
        }
        return loopUniversal(bytes, start + LOOKUP_LENGTH, end, bmLoBytes, bmHiBytes, except);
    }

    private static int loopUniversal(byte[] bytes, int pos, int end, byte[] bmLoBytes, byte[] bmHiBytes, boolean except)
    {
        ByteVector bmLo = ByteVector.fromArray(LOOKUP_SPECIES, bmLoBytes, 0);
        ByteVector bmHi = ByteVector.fromArray(LOOKUP_SPECIES, bmHiBytes, 0);
        ByteVector bitMask = ByteVector.fromArray(LOOKUP_SPECIES, BIT_MASK_16, 0);
        int unrolledLimit = end - LOOKUP_UNROLLED_2;
        for (; pos <= unrolledLimit; pos += LOOKUP_UNROLLED_2) {
            ByteVector x0 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            ByteVector lo0 = x0.and((byte) 0x0F);
            ByteVector t0 = lo0.selectFrom(bmLo).blend(lo0.selectFrom(bmHi), x0.test(IS_NEGATIVE))
                    .and(highNibble(x0).selectFrom(bitMask));
            ByteVector x1 = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos + LOOKUP_LENGTH);
            ByteVector lo1 = x1.and((byte) 0x0F);
            ByteVector t1 = lo1.selectFrom(bmLo).blend(lo1.selectFrom(bmHi), x1.test(IS_NEGATIVE))
                    .and(highNibble(x1).selectFrom(bitMask));
            boolean hit = except
                    ? t0.lanewise(UMIN, t1).compare(EQ, (byte) 0).anyTrue()
                    : t0.or(t1).compare(NE, (byte) 0).anyTrue();
            if (hit) {
                VectorMask<Byte> m0 = t0.compare(NE, (byte) 0);
                return hasHit(m0, except)
                        ? pos + firstHit(m0, except)
                        : pos + LOOKUP_LENGTH + firstHit(t1.compare(NE, (byte) 0), except);
            }
        }
        int singleLimit = end - LOOKUP_LENGTH;
        if (pos < singleLimit) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, pos);
            ByteVector lo = x.and((byte) 0x0F);
            VectorMask<Byte> m = lo.selectFrom(bmLo).blend(lo.selectFrom(bmHi), x.test(IS_NEGATIVE))
                    .and(highNibble(x).selectFrom(bitMask)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return pos + firstHit(m, except);
            }
            pos += LOOKUP_LENGTH;
        }
        if (pos < end) {
            ByteVector x = ByteVector.fromArray(LOOKUP_SPECIES, bytes, singleLimit);
            ByteVector lo = x.and((byte) 0x0F);
            VectorMask<Byte> m = lo.selectFrom(bmLo).blend(lo.selectFrom(bmHi), x.test(IS_NEGATIVE))
                    .and(highNibble(x).selectFrom(bitMask)).compare(NE, (byte) 0);
            if (hasHit(m, except)) {
                return singleLimit + firstHit(m, except);
            }
        }
        return -1;
    }

    private static ByteVector highNibble(ByteVector x)
    {
        if (USE_SHORT_HIGH_NIBBLE_SHIFT) {
            return x.reinterpretAsShorts().lanewise(LSHR, 4).reinterpretAsBytes().and((byte) 0x0F);
        }
        return x.lanewise(LSHR, 4);
    }

    private static boolean hasHit(VectorMask<Byte> mask, boolean except)
    {
        return except ? !mask.allTrue() : mask.anyTrue();
    }

    private static boolean hasHitFour(VectorMask<Byte> m0, VectorMask<Byte> m1, VectorMask<Byte> m2, VectorMask<Byte> m3, boolean except)
    {
        return except
                ? !m0.and(m1).and(m2.and(m3)).allTrue()
                : m0.or(m1).or(m2.or(m3)).anyTrue();
    }

    private static int firstHit(VectorMask<Byte> mask, boolean except)
    {
        return (except ? mask.not() : mask).firstTrue();
    }
}
