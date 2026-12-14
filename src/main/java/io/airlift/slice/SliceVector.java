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

import java.util.Arrays;

import static java.lang.Long.numberOfTrailingZeros;
import static jdk.incubator.vector.VectorOperators.EQ;

/**
 * Vectorized byte and pattern search helpers for {@link Slice}.
 * Kept in a separate class so that {@link Slice} works without the
 * {@code jdk.incubator.vector} module.
 */
final class SliceVector
{
    // Cap at 512 bits so mask.toLong() always holds every lane and dispatch covers 16..64B widths
    private static final VectorSpecies<Byte> SPECIES = ByteVector.SPECIES_PREFERRED.length() >= 16
            ? (ByteVector.SPECIES_PREFERRED.length() <= 64 ? ByteVector.SPECIES_PREFERRED : ByteVector.SPECIES_512)
            : ByteVector.SPECIES_128;
    private static final int LENGTH = SPECIES.length();
    private static final int UNROLLED_LENGTH = 4 * LENGTH;

    private SliceVector() {}

    /**
     * Finds the first occurrence of {@code target} in {@code bytes[start .. end)}, returning
     * its index into {@code bytes} or {@code -1}. Caller guarantees {@code end - start >= 16}.
     */
    static int indexOfByte(byte[] bytes, int start, int end, byte target)
    {
        int length = end - start;
        // Inputs shorter than two preferred vectors use two overlapping loads of the widest species that fits
        if (length <= 32) {
            VectorMask<Byte> m0 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, start).compare(EQ, target);
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, end - 16).compare(EQ, target);
            return m1.anyTrue() ? (end - 16) + m1.firstTrue() : -1;
        }
        if (LENGTH >= 64 && length < 64) {
            VectorMask<Byte> m0 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, start).compare(EQ, target);
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, end - 32).compare(EQ, target);
            return m1.anyTrue() ? (end - 32) + m1.firstTrue() : -1;
        }
        if (LENGTH > 16 && length <= 2 * LENGTH) {
            VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, start).compare(EQ, target);
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, end - LENGTH).compare(EQ, target);
            return m1.anyTrue() ? (end - LENGTH) + m1.firstTrue() : -1;
        }
        return indexOfByteLoop(bytes, start, end, target);
    }

    private static int indexOfByteLoop(byte[] bytes, int pos, int end, byte target)
    {
        ByteVector needle = ByteVector.broadcast(SPECIES, target);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, pos).compare(EQ, needle);
            VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH).compare(EQ, needle);
            VectorMask<Byte> m2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH).compare(EQ, needle);
            VectorMask<Byte> m3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH).compare(EQ, needle);
            if (m0.or(m1).or(m2.or(m3)).anyTrue()) {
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
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, pos).compare(EQ, needle);
            if (m.anyTrue()) {
                return pos + m.firstTrue();
            }
        }
        if (pos < end) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, singleLimit).compare(EQ, needle);
            if (m.anyTrue()) {
                return singleLimit + m.firstTrue();
            }
        }
        return -1;
    }

    /**
     * Finds the first occurrence of {@code first} or {@code second} in {@code bytes[start .. end)},
     * returning its index into {@code bytes} or {@code -1}. Caller guarantees {@code end - start >= 16}.
     */
    static int indexOfAnyByte(byte[] bytes, int start, int end, byte first, byte second)
    {
        int length = end - start;
        // Inputs shorter than two preferred vectors use two overlapping loads of the widest species that fits
        if (length <= 32) {
            ByteVector v0 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, start);
            VectorMask<Byte> m0 = v0.compare(EQ, first).or(v0.compare(EQ, second));
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            ByteVector v1 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, end - 16);
            VectorMask<Byte> m1 = v1.compare(EQ, first).or(v1.compare(EQ, second));
            return m1.anyTrue() ? (end - 16) + m1.firstTrue() : -1;
        }
        if (LENGTH >= 64 && length < 64) {
            ByteVector v0 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, start);
            VectorMask<Byte> m0 = v0.compare(EQ, first).or(v0.compare(EQ, second));
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            ByteVector v1 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, end - 32);
            VectorMask<Byte> m1 = v1.compare(EQ, first).or(v1.compare(EQ, second));
            return m1.anyTrue() ? (end - 32) + m1.firstTrue() : -1;
        }
        if (LENGTH > 16 && length <= 2 * LENGTH) {
            ByteVector v0 = ByteVector.fromArray(SPECIES, bytes, start);
            VectorMask<Byte> m0 = v0.compare(EQ, first).or(v0.compare(EQ, second));
            if (m0.anyTrue()) {
                return start + m0.firstTrue();
            }
            ByteVector v1 = ByteVector.fromArray(SPECIES, bytes, end - LENGTH);
            VectorMask<Byte> m1 = v1.compare(EQ, first).or(v1.compare(EQ, second));
            return m1.anyTrue() ? (end - LENGTH) + m1.firstTrue() : -1;
        }
        return indexOfAnyByteLoop(bytes, start, end, first, second);
    }

    private static int indexOfAnyByteLoop(byte[] bytes, int pos, int end, byte first, byte second)
    {
        ByteVector vFirst = ByteVector.broadcast(SPECIES, first);
        ByteVector vSecond = ByteVector.broadcast(SPECIES, second);
        int unrolledLimit = end - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            ByteVector b0 = ByteVector.fromArray(SPECIES, bytes, pos);
            ByteVector b1 = ByteVector.fromArray(SPECIES, bytes, pos + LENGTH);
            ByteVector b2 = ByteVector.fromArray(SPECIES, bytes, pos + 2 * LENGTH);
            ByteVector b3 = ByteVector.fromArray(SPECIES, bytes, pos + 3 * LENGTH);
            VectorMask<Byte> m0 = b0.compare(EQ, vFirst).or(b0.compare(EQ, vSecond));
            VectorMask<Byte> m1 = b1.compare(EQ, vFirst).or(b1.compare(EQ, vSecond));
            VectorMask<Byte> m2 = b2.compare(EQ, vFirst).or(b2.compare(EQ, vSecond));
            VectorMask<Byte> m3 = b3.compare(EQ, vFirst).or(b3.compare(EQ, vSecond));
            if (m0.or(m1).or(m2.or(m3)).anyTrue()) {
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
        }
        int singleLimit = end - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            ByteVector b = ByteVector.fromArray(SPECIES, bytes, pos);
            VectorMask<Byte> m = b.compare(EQ, vFirst).or(b.compare(EQ, vSecond));
            if (m.anyTrue()) {
                return pos + m.firstTrue();
            }
        }
        if (pos < end) {
            ByteVector b = ByteVector.fromArray(SPECIES, bytes, singleLimit);
            VectorMask<Byte> m = b.compare(EQ, vFirst).or(b.compare(EQ, vSecond));
            if (m.anyTrue()) {
                return singleLimit + m.firstTrue();
            }
        }
        return -1;
    }

    /**
     * Finds the last occurrence of {@code target} in {@code bytes[start .. end)}, returning
     * its index into {@code bytes} or {@code -1}. Caller guarantees {@code end - start >= 16}.
     */
    static int lastIndexOfByte(byte[] bytes, int start, int end, byte target)
    {
        int length = end - start;
        // Inputs shorter than two preferred vectors use two overlapping loads of the widest species that fits
        if (length <= 32) {
            VectorMask<Byte> m0 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, end - 16).compare(EQ, target);
            if (m0.anyTrue()) {
                return (end - 16) + m0.lastTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(ByteVector.SPECIES_128, bytes, start).compare(EQ, target);
            return m1.anyTrue() ? start + m1.lastTrue() : -1;
        }
        if (LENGTH >= 64 && length < 64) {
            VectorMask<Byte> m0 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, end - 32).compare(EQ, target);
            if (m0.anyTrue()) {
                return (end - 32) + m0.lastTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(ByteVector.SPECIES_256, bytes, start).compare(EQ, target);
            return m1.anyTrue() ? start + m1.lastTrue() : -1;
        }
        if (LENGTH > 16 && length <= 2 * LENGTH) {
            VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, end - LENGTH).compare(EQ, target);
            if (m0.anyTrue()) {
                return (end - LENGTH) + m0.lastTrue();
            }
            VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, start).compare(EQ, target);
            return m1.anyTrue() ? start + m1.lastTrue() : -1;
        }
        return lastIndexOfByteLoop(bytes, start, end, target);
    }

    private static int lastIndexOfByteLoop(byte[] bytes, int start, int pos, byte target)
    {
        ByteVector needle = ByteVector.broadcast(SPECIES, target);
        for (; pos - start >= UNROLLED_LENGTH; pos -= UNROLLED_LENGTH) {
            VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, bytes, pos - LENGTH).compare(EQ, needle);
            VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, bytes, pos - 2 * LENGTH).compare(EQ, needle);
            VectorMask<Byte> m2 = ByteVector.fromArray(SPECIES, bytes, pos - 3 * LENGTH).compare(EQ, needle);
            VectorMask<Byte> m3 = ByteVector.fromArray(SPECIES, bytes, pos - 4 * LENGTH).compare(EQ, needle);
            if (m0.or(m1).or(m2.or(m3)).anyTrue()) {
                if (m0.anyTrue()) {
                    return (pos - LENGTH) + m0.lastTrue();
                }
                if (m1.anyTrue()) {
                    return (pos - 2 * LENGTH) + m1.lastTrue();
                }
                if (m2.anyTrue()) {
                    return (pos - 3 * LENGTH) + m2.lastTrue();
                }
                return (pos - 4 * LENGTH) + m3.lastTrue();
            }
        }
        for (; pos - start > LENGTH; pos -= LENGTH) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, pos - LENGTH).compare(EQ, needle);
            if (m.anyTrue()) {
                return (pos - LENGTH) + m.lastTrue();
            }
        }
        if (pos > start) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, bytes, start).compare(EQ, needle);
            if (m.anyTrue()) {
                return start + m.lastTrue();
            }
        }
        return -1;
    }

    /**
     * Finds the first occurrence of {@code needle[needleOffset .. needleOffset + patternLength)}
     * starting at a position in {@code [start, limit)}, returning its index into {@code haystack}
     * or {@code -1}. Caller guarantees {@code patternLength >= 2} and {@code limit - start >= 16}.
     */
    static int indexOf(byte[] haystack, int start, int limit, byte[] needle, int needleOffset, int patternLength)
    {
        int candidates = limit - start;
        byte first = needle[needleOffset];
        byte last = needle[needleOffset + patternLength - 1];
        int lastDelta = patternLength - 1;

        if (candidates < LENGTH) {
            if (LENGTH >= 64 && candidates >= 32) {
                return indexOfSmall256(haystack, start, limit, needle, needleOffset, patternLength, first, last, lastDelta);
            }
            return indexOfSmall128(haystack, start, limit, needle, needleOffset, patternLength, first, last, lastDelta);
        }
        return indexOfLoop(haystack, start, limit, needle, needleOffset, patternLength, first, last, lastDelta);
    }

    private static int indexOfSmall128(byte[] haystack, int start, int limit, byte[] needle, int needleOffset, int patternLength, byte first, byte last, int lastDelta)
    {
        ByteVector vFirst = ByteVector.broadcast(ByteVector.SPECIES_128, first);
        ByteVector vLast = ByteVector.broadcast(ByteVector.SPECIES_128, last);
        int singleLimit = limit - 16;
        for (int pos = start; pos < singleLimit; pos += 16) {
            long bits = ByteVector.fromArray(ByteVector.SPECIES_128, haystack, pos).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(ByteVector.SPECIES_128, haystack, pos + lastDelta).compare(EQ, vLast))
                    .toLong();
            if (bits != 0) {
                int found = checkCandidateBits(haystack, pos, needle, needleOffset, patternLength, bits);
                if (found >= 0) {
                    return found;
                }
            }
        }
        long bits = ByteVector.fromArray(ByteVector.SPECIES_128, haystack, singleLimit).compare(EQ, vFirst)
                .and(ByteVector.fromArray(ByteVector.SPECIES_128, haystack, singleLimit + lastDelta).compare(EQ, vLast))
                .toLong();
        return bits != 0 ? checkCandidateBits(haystack, singleLimit, needle, needleOffset, patternLength, bits) : -1;
    }

    private static int indexOfSmall256(byte[] haystack, int start, int limit, byte[] needle, int needleOffset, int patternLength, byte first, byte last, int lastDelta)
    {
        ByteVector vFirst = ByteVector.broadcast(ByteVector.SPECIES_256, first);
        ByteVector vLast = ByteVector.broadcast(ByteVector.SPECIES_256, last);
        long bits = ByteVector.fromArray(ByteVector.SPECIES_256, haystack, start).compare(EQ, vFirst)
                .and(ByteVector.fromArray(ByteVector.SPECIES_256, haystack, start + lastDelta).compare(EQ, vLast))
                .toLong();
        if (bits != 0) {
            int found = checkCandidateBits(haystack, start, needle, needleOffset, patternLength, bits);
            if (found >= 0) {
                return found;
            }
        }
        int tail = limit - 32;
        if (tail > start) {
            long tailBits = ByteVector.fromArray(ByteVector.SPECIES_256, haystack, tail).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(ByteVector.SPECIES_256, haystack, tail + lastDelta).compare(EQ, vLast))
                    .toLong();
            if (tailBits != 0) {
                return checkCandidateBits(haystack, tail, needle, needleOffset, patternLength, tailBits);
            }
        }
        return -1;
    }

    private static int indexOfLoop(byte[] haystack, int pos, int limit, byte[] needle, int needleOffset, int patternLength, byte first, byte last, int lastDelta)
    {
        ByteVector vFirst = ByteVector.broadcast(SPECIES, first);
        ByteVector vLast = ByteVector.broadcast(SPECIES, last);
        int unrolledLimit = limit - UNROLLED_LENGTH;
        for (; pos <= unrolledLimit; pos += UNROLLED_LENGTH) {
            VectorMask<Byte> m0 = ByteVector.fromArray(SPECIES, haystack, pos).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, pos + lastDelta).compare(EQ, vLast));
            VectorMask<Byte> m1 = ByteVector.fromArray(SPECIES, haystack, pos + LENGTH).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, pos + LENGTH + lastDelta).compare(EQ, vLast));
            VectorMask<Byte> m2 = ByteVector.fromArray(SPECIES, haystack, pos + 2 * LENGTH).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, pos + 2 * LENGTH + lastDelta).compare(EQ, vLast));
            VectorMask<Byte> m3 = ByteVector.fromArray(SPECIES, haystack, pos + 3 * LENGTH).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, pos + 3 * LENGTH + lastDelta).compare(EQ, vLast));
            if (m0.or(m1).or(m2.or(m3)).anyTrue()) {
                long b0 = m0.toLong();
                if (b0 != 0) {
                    int found = checkCandidateBits(haystack, pos, needle, needleOffset, patternLength, b0);
                    if (found >= 0) {
                        return found;
                    }
                }
                long b1 = m1.toLong();
                if (b1 != 0) {
                    int found = checkCandidateBits(haystack, pos + LENGTH, needle, needleOffset, patternLength, b1);
                    if (found >= 0) {
                        return found;
                    }
                }
                long b2 = m2.toLong();
                if (b2 != 0) {
                    int found = checkCandidateBits(haystack, pos + 2 * LENGTH, needle, needleOffset, patternLength, b2);
                    if (found >= 0) {
                        return found;
                    }
                }
                long b3 = m3.toLong();
                if (b3 != 0) {
                    int found = checkCandidateBits(haystack, pos + 3 * LENGTH, needle, needleOffset, patternLength, b3);
                    if (found >= 0) {
                        return found;
                    }
                }
            }
        }
        int singleLimit = limit - LENGTH;
        for (; pos < singleLimit; pos += LENGTH) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, haystack, pos).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, pos + lastDelta).compare(EQ, vLast));
            if (m.anyTrue()) {
                int found = checkCandidateBits(haystack, pos, needle, needleOffset, patternLength, m.toLong());
                if (found >= 0) {
                    return found;
                }
            }
        }
        if (pos < limit) {
            VectorMask<Byte> m = ByteVector.fromArray(SPECIES, haystack, singleLimit).compare(EQ, vFirst)
                    .and(ByteVector.fromArray(SPECIES, haystack, singleLimit + lastDelta).compare(EQ, vLast));
            if (m.anyTrue()) {
                return checkCandidateBits(haystack, singleLimit, needle, needleOffset, patternLength, m.toLong());
            }
        }
        return -1;
    }

    private static int checkCandidateBits(byte[] haystack, int pos, byte[] needle, int needleOffset, int patternLength, long bits)
    {
        if (patternLength == 2) {
            return pos + numberOfTrailingZeros(bits);
        }
        byte second = needle[needleOffset + 1];
        if (patternLength == 3) {
            while (bits != 0) {
                int candidate = pos + numberOfTrailingZeros(bits);
                if (haystack[candidate + 1] == second) {
                    return candidate;
                }
                bits &= bits - 1;
            }
            return -1;
        }
        if (patternLength == 4) {
            byte third = needle[needleOffset + 2];
            while (bits != 0) {
                int candidate = pos + numberOfTrailingZeros(bits);
                if (haystack[candidate + 1] == second && haystack[candidate + 2] == third) {
                    return candidate;
                }
                bits &= bits - 1;
            }
            return -1;
        }
        int innerEnd = patternLength - 1;
        while (bits != 0) {
            int candidate = pos + numberOfTrailingZeros(bits);
            if (haystack[candidate + 1] == second && Arrays.equals(haystack, candidate + 2, candidate + innerEnd, needle, needleOffset + 2, needleOffset + innerEnd)) {
                return candidate;
            }
            bits &= bits - 1;
        }
        return -1;
    }
}
