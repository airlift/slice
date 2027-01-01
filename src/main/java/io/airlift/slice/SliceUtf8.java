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
import java.util.Arrays;
import java.util.OptionalInt;

import static io.airlift.slice.Preconditions.checkArgument;
import static io.airlift.slice.Preconditions.verify;
import static java.lang.Character.MAX_CODE_POINT;
import static java.lang.Character.MAX_SURROGATE;
import static java.lang.Character.MIN_SUPPLEMENTARY_CODE_POINT;
import static java.lang.Character.MIN_SURROGATE;
import static java.lang.Integer.toHexString;
import static java.lang.invoke.MethodHandles.byteArrayViewVarHandle;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;

/**
 * Utility methods for UTF-8 encoded slices.
 */
public final class SliceUtf8
{
    private SliceUtf8() {}

    private static final int MIN_HIGH_SURROGATE_CODE_POINT = 0xD800;
    private static final int REPLACEMENT_CODE_POINT = 0xFFFD;

    private static final VarHandle SHORT_HANDLE = byteArrayViewVarHandle(short[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_HANDLE = byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG_HANDLE = byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private static final int TOP_MASK32 = 0x8080_8080;
    private static final long TOP_MASK64 = 0x8080_8080_8080_8080L;

    // isAscii (backing reverse, fixInvalidUtf8, toCodePoints and codePointByteLengths),
    // toUpperCase, toLowerCase, countCodePoints and offsetOfCodePoint fall back to scalar/SWAR
    // paths instead of requiring jdk.incubator.vector (unlike isUtf8, which requires the module
    // for slices of at least VECTOR_UTF8_THRESHOLD bytes). The validation in fixInvalidUtf8 and
    // compareUtf16BE goes through isUtf8WithFallback, which falls back to SWAR as well.
    private static final boolean HAS_VECTOR_API = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();

    // Inputs at least this long enter Utf8Vector.isUtf8, which uses the Vector API (checking
    // inputs shorter than the preferred vector width for ASCII before falling back to SWAR).
    // compareUtf16BE also uses it as the minimum length of a common prefix worth validating.
    private static final int VECTOR_UTF8_THRESHOLD = 16;

    // Short strings do not amortize the setup and tail of the word decoder.
    private static final int SWAR_BYTE_LENGTHS_THRESHOLD = 128;

    // Copying a prefilled array avoids a separate fill for short ASCII text. Cap the template
    // at 4 KiB to cover kilobyte-sized strings while limiting the memory retained by this class.
    private static final byte[] ASCII_LENGTHS = repeatedLengths(4 * 1024, (byte) 1);
    private static final long[] LENGTHS_BY_CONTINUATION_MASK = createLengthsByContinuationMask();

    // Case-fold and white-space tables live in per-feature nested classes so a feature only
    // pays the ~1.1M Character.* lookups when it is actually called: callers that only need
    // UTF-8 length, slicing, or validation never load any of them, and toUpperCase never
    // triggers the lowercase or white-space loops. See LowerCodePoints etc. below.

    /**
     * Does the slice contain only 7-bit ASCII characters.
     */
    public static boolean isAscii(Slice utf8)
    {
        return isAscii(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Does the slice range contain only 7-bit ASCII characters.
     */
    public static boolean isAscii(Slice utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return isAscii(utf8.byteArray(), utf8.byteArrayOffset() + offset, length);
    }

    /**
     * Does the byte array range contain only 7-bit ASCII characters.
     */
    public static boolean isAscii(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return isAsciiRaw(utf8, offset, length);
    }

    private static boolean isAsciiRaw(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (utf8Length < Long.BYTES) {
            return isAsciiSmall(utf8, utf8Offset, utf8Length);
        }
        if (((long) LONG_HANDLE.get(utf8, utf8Offset) & TOP_MASK64) != 0) {
            return false;
        }
        if (utf8Length <= 2 * Long.BYTES) {
            return ((long) LONG_HANDLE.get(utf8, utf8Offset + utf8Length - Long.BYTES) & TOP_MASK64) == 0;
        }
        if (HAS_VECTOR_API) {
            return Utf8Vector.isAscii(utf8, utf8Offset, utf8Length);
        }
        return isAsciiSwar(utf8, utf8Offset + Long.BYTES, utf8Offset + utf8Length);
    }

    private static boolean isAsciiSmall(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (utf8Length >= Integer.BYTES) {
            int words = (int) INT_HANDLE.get(utf8, utf8Offset)
                    | (int) INT_HANDLE.get(utf8, utf8Offset + utf8Length - Integer.BYTES);
            return (words & TOP_MASK32) == 0;
        }
        if (utf8Length >= Short.BYTES) {
            int words = (short) SHORT_HANDLE.get(utf8, utf8Offset)
                    | (short) SHORT_HANDLE.get(utf8, utf8Offset + utf8Length - Short.BYTES);
            return (words & 0x8080) == 0;
        }
        return utf8Length == 0 || utf8[utf8Offset] >= 0;
    }

    /**
     * Checks {@code [pos, end)} for 7-bit ASCII using 8-byte SWAR loads.
     * Callers must ensure {@code end - pos >= Long.BYTES}.
     */
    static boolean isAsciiSwar(byte[] utf8, int pos, int end)
    {
        int limit32 = end - 4 * Long.BYTES;
        for (; pos <= limit32; pos += 4 * Long.BYTES) {
            long w0 = (long) LONG_HANDLE.get(utf8, pos);
            long w1 = (long) LONG_HANDLE.get(utf8, pos + Long.BYTES);
            long w2 = (long) LONG_HANDLE.get(utf8, pos + 2 * Long.BYTES);
            long w3 = (long) LONG_HANDLE.get(utf8, pos + 3 * Long.BYTES);
            if ((((w0 | w1) | (w2 | w3)) & TOP_MASK64) != 0) {
                return false;
            }
        }
        int limit = end - Long.BYTES;
        for (; pos < limit; pos += Long.BYTES) {
            if (((long) LONG_HANDLE.get(utf8, pos) & TOP_MASK64) != 0) {
                return false;
            }
        }
        return ((long) LONG_HANDLE.get(utf8, limit) & TOP_MASK64) == 0;
    }

    /**
     * Returns whether the slice contains valid UTF-8, rejecting overlong encodings,
     * surrogate code points, and code points above U+10FFFF.
     * <p>
     * Slices of at least 16 bytes are validated with the Vector API, which requires
     * the {@code jdk.incubator.vector} module to be added to the JVM.
     */
    public static boolean isUtf8(Slice utf8)
    {
        int length = utf8.length();
        if (length < VECTOR_UTF8_THRESHOLD) {
            return isUtf8Raw(utf8.byteArray(), utf8.byteArrayOffset(), length);
        }
        return Utf8Vector.isUtf8(utf8.byteArray(), utf8.byteArrayOffset(), length);
    }

    private static boolean isUtf8WithFallback(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (HAS_VECTOR_API && utf8Length >= VECTOR_UTF8_THRESHOLD) {
            return Utf8Vector.isUtf8(utf8, utf8Offset, utf8Length);
        }
        return isUtf8Raw(utf8, utf8Offset, utf8Length);
    }

    static boolean isUtf8Raw(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (utf8Length < Long.BYTES) {
            long word = loadPartialWord(utf8, utf8Offset, utf8Length);
            return (word & TOP_MASK64) == 0 || validateUtf8Word(word, 0, 0) >= 0;
        }
        if (utf8Length < 2 * Long.BYTES) {
            long first = (long) LONG_HANDLE.get(utf8, utf8Offset);
            long last = (long) LONG_HANDLE.get(utf8, utf8Offset + utf8Length - Long.BYTES);
            if (((first | last) & TOP_MASK64) == 0) {
                return true;
            }
        }
        return isUtf8RawLoop(utf8, utf8Offset, utf8Length);
    }

    /**
     * Validates UTF-8 in 8-byte words with an overlapping tail word.
     * Callers must ensure {@code utf8Length >= Long.BYTES}.
     */
    private static boolean isUtf8RawLoop(byte[] utf8, int utf8Offset, int utf8Length)
    {
        // Single pass over 8-byte words. Multibyte sequences that cross a word boundary are handled by
        // carrying the lanes that still expect continuation bytes over to the next word.
        int tailOffset = utf8Length & ~(Long.BYTES - 1);
        long expected = 0;
        for (int offset = 0; offset < tailOffset; offset += Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + offset);
            // ASCII words need no validation unless the previous word left a sequence open.
            if (((word & TOP_MASK64) | expected) != 0) {
                expected = validateUtf8Word(word, previousByte(utf8, utf8Offset, offset), expected);
                if (expected < 0) {
                    return false;
                }
            }
        }

        // Validate the remaining bytes as a zero padded word. Padding bytes are ASCII, so a
        // sequence truncated by the end of the input fails the continuation check.
        int remaining = utf8Length - tailOffset;
        if (remaining == 0) {
            return expected == 0;
        }
        // Re-read the last word and shift out the bytes that were already validated.
        long word = (long) LONG_HANDLE.get(utf8, utf8Offset + utf8Length - Long.BYTES) >>> ((Long.BYTES - remaining) * Byte.SIZE);
        return ((word & TOP_MASK64) | expected) == 0 || validateUtf8Word(word, previousByte(utf8, utf8Offset, tailOffset), expected) >= 0;
    }

    private static long previousByte(byte[] utf8, int utf8Offset, int offset)
    {
        return offset == 0 ? 0 : utf8[utf8Offset + offset - 1] & 0xFFL;
    }

    private static long loadPartialWord(byte[] bytes, int offset, int length)
    {
        long word = 0;
        int shift = 0;
        if (length >= Integer.BYTES) {
            word = (int) INT_HANDLE.get(bytes, offset) & 0xFFFF_FFFFL;
            offset += Integer.BYTES;
            shift = Integer.SIZE;
        }
        if ((length & 2) != 0) {
            word |= ((short) SHORT_HANDLE.get(bytes, offset) & 0xFFFFL) << shift;
            offset += Short.BYTES;
            shift += Short.SIZE;
        }
        if ((length & 1) != 0) {
            word |= (bytes[offset] & 0xFFL) << shift;
        }
        return word;
    }

    /**
     * Validates eight bytes of UTF-8 at once, in the style of the Keiser and Lemire lookup algorithm
     * but with SWAR bit tricks instead of vector table lookups. Words are little endian, so lane
     * {@code i} holds byte {@code i} and the preceding byte is in the lower lane.
     *
     * @param previousByte the byte preceding the word, or zero at the start of the input
     * @param expected top bits of the lanes that must hold continuation bytes because of leading
     * bytes before the word
     * @return a negative value if the word is invalid, otherwise the {@code expected} mask for the next word
     */
    private static long validateUtf8Word(long word, long previousByte, long expected)
    {
        // Classify every byte: continuation 10xx_xxxx, leading 11xx_xxxx, 111x_xxxx and 1111_xxxx.
        long continuation = word & ~(word << 1) & TOP_MASK64;
        long lead = word & (word << 1) & TOP_MASK64;
        long lead3 = lead & (word << 2);
        long lead4 = lead3 & (word << 3);

        // Structure: a byte must be a continuation byte exactly when it is the second byte after a
        // leading byte, the third byte after a three or four byte leading byte, or the fourth byte
        // after a four byte leading byte.
        expected |= (lead << 8) | (lead3 << 16) | (lead4 << 24);
        long error = continuation ^ expected;

        // Ranges: reject overlong encodings, surrogates and code points above U+10FFFF.
        // Leading bytes C0, C1 and F5..FF are always invalid.
        error |= zeroBytes((word & 0xFEFE_FEFE_FEFE_FEFEL) ^ 0xC0C0_C0C0_C0C0_C0C0L);
        error |= lead4 & (((word & 0x0F0F_0F0F_0F0F_0F0FL) + 0x0B0B_0B0B_0B0B_0B0BL) << 3);
        // Leading bytes E0, ED, F0 and F4 restrict the continuation byte that follows: E0 rejects
        // 80..9F (overlong), ED rejects A0..BF (surrogate), F0 rejects 80..8F (overlong) and F4
        // rejects 90..BF (above U+10FFFF). For each lane build the leading byte that its continuation
        // byte would make invalid, and compare it with the preceding byte.
        long prev1 = (word << 8) | previousByte;
        long atLeast0xA0 = (word >>> 5) & 0x0101_0101_0101_0101L;
        long atLeast0x90 = atLeast0xA0 | ((word >>> 4) & 0x0101_0101_0101_0101L);
        error |= zeroBytes(prev1 ^ (0xE0E0_E0E0_E0E0_E0E0L | (atLeast0xA0 * 0x0D)));
        error |= zeroBytes(prev1 ^ (0xF0F0_F0F0_F0F0_F0F0L | (atLeast0x90 * 0x04)));

        if (error != 0) {
            return -1;
        }
        // Lanes of the next word that must hold continuation bytes of sequences started in this word.
        return (lead >>> 56) | (lead3 >>> 48) | (lead4 >>> 40);
    }

    /**
     * Returns the top bit of every lane whose byte is zero.
     */
    private static long zeroBytes(long word)
    {
        return ~(((word & 0x7F7F_7F7F_7F7F_7F7FL) + 0x7F7F_7F7F_7F7F_7F7FL) | word) & TOP_MASK64;
    }

    /**
     * Counts the code points within UTF-8 encoded slice.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int countCodePoints(Slice utf8)
    {
        return countCodePoints(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Counts the code points within UTF-8 encoded byte array range.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int countCodePoints(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return countCodePoints(utf8, offset, length, 0, length);
    }

    /**
     * Counts the code points within UTF-8 encoded slice up to {@code length}.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int countCodePoints(Slice utf8, int offset, int length)
    {
        return countCodePoints(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), offset, length);
    }

    private static int countCodePoints(byte[] utf8, int utf8Offset, int utf8Length, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8Length);

        // Quick exit if empty string
        if (length == 0) {
            return 0;
        }

        int start = utf8Offset + offset;
        int continuationBytesCount;
        if (length < Long.BYTES) {
            if (isAsciiSmall(utf8, start, length)) {
                return length;
            }
            continuationBytesCount = countContinuationBytesSwar(utf8, start, length);
        }
        else if (length < VECTOR_UTF8_THRESHOLD) {
            long w = (long) LONG_HANDLE.get(utf8, start)
                    | (long) LONG_HANDLE.get(utf8, start + length - Long.BYTES);
            if ((w & TOP_MASK64) == 0) {
                return length;
            }
            continuationBytesCount = countContinuationBytesSwar(utf8, start, length);
        }
        else {
            continuationBytesCount = HAS_VECTOR_API
                    ? Utf8Vector.countContinuationBytes(utf8, start, length)
                    : countContinuationBytesSwar(utf8, start, length);
        }
        verify(continuationBytesCount <= length);
        return length - continuationBytesCount;
    }

    static int countContinuationBytesSwar(byte[] utf8, int pos, int length)
    {
        int end = pos + length;
        int continuationBytesCount = 0;
        int lastLongStart = end - 8;
        for (; pos <= lastLongStart; pos += 8) {
            continuationBytesCount += countContinuationBytes((long) LONG_HANDLE.get(utf8, pos));
        }
        if (pos <= end - 4) {
            continuationBytesCount += countContinuationBytes((int) INT_HANDLE.get(utf8, pos));
            pos += 4;
        }
        for (; pos < end; pos++) {
            continuationBytesCount += countContinuationBytes(utf8[pos]);
        }
        return continuationBytesCount;
    }

    /**
     * Gets the substring starting at {@code codePointStart} and extending for
     * {@code codePointLength} code points.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static Slice substring(Slice utf8, int codePointStart, int codePointLength)
    {
        return substring(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), codePointStart, codePointLength);
    }

    /**
     * Gets the substring within byte array range starting at {@code codePointStart}
     * and extending for {@code codePointLength} code points.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static Slice substring(byte[] utf8, int offset, int length, int codePointStart, int codePointLength)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return substringRaw(utf8, offset, length, codePointStart, codePointLength);
    }

    private static Slice substringRaw(byte[] utf8, int utf8Offset, int utf8Length, int codePointStart, int codePointLength)
    {
        checkArgument(codePointStart >= 0, "codePointStart is negative");
        checkArgument(codePointLength >= 0, "codePointLength is negative");

        int indexStart = offsetOfCodePoint(utf8, utf8Offset, utf8Length, codePointStart);
        if (indexStart < 0) {
            throw new IllegalArgumentException("UTF-8 does not contain " + codePointStart + " code points");
        }
        if (codePointLength == 0) {
            return Slices.EMPTY_SLICE;
        }
        int indexEnd = offsetOfCodePoint(utf8, utf8Offset, utf8Length, indexStart, codePointLength - 1);
        if (indexEnd < 0) {
            throw new IllegalArgumentException("UTF-8 does not contain " + (codePointStart + codePointLength) + " code points");
        }
        indexEnd += lengthOfCodePoint(utf8, utf8Offset, utf8Length, indexEnd);
        if (indexEnd > utf8Length) {
            throw new InvalidUtf8Exception("UTF-8 is not well formed");
        }
        return Slices.wrappedBuffer(utf8, utf8Offset + indexStart, indexEnd - indexStart);
    }

    /**
     * Reverses the slice code point by code point.
     * <p>
     * Note: Invalid UTF-8 sequences are copied directly to the output.
     */
    public static Slice reverse(Slice utf8)
    {
        return reverse(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Reverses a UTF-8 byte array range code point by code point.
     * <p>
     * Note: Invalid UTF-8 sequences are copied directly to the output.
     */
    public static Slice reverse(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return reverseRaw(utf8, offset, length);
    }

    private static Slice reverseRaw(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (isAsciiRaw(utf8, utf8Offset, utf8Length)) {
            return reverseRawAscii(utf8, utf8Offset, utf8Length);
        }

        Slice reverse = Slices.allocate(utf8Length);

        int forwardPosition = 0;
        int reversePosition = utf8Length;
        while (forwardPosition < utf8Length) {
            int codePointLength = lengthOfCodePointSafeRaw(utf8, utf8Offset, utf8Length, forwardPosition);

            // backup the reverse pointer
            reversePosition -= codePointLength;
            if (reversePosition < 0) {
                // this should not happen
                throw new InvalidUtf8Exception("UTF-8 is not well formed");
            }
            // copy the character
            copyUtf8SequenceUnsafe(utf8, utf8Offset, forwardPosition, reverse, reversePosition, codePointLength);

            forwardPosition += codePointLength;
        }
        return reverse;
    }

    private static Slice reverseRawAscii(byte[] utf8, int utf8Offset, int utf8Length)
    {
        Slice reverse = Slices.allocate(utf8Length);
        int sourcePosition = utf8Length;
        int destinationPosition = 0;

        while (sourcePosition >= Long.BYTES) {
            sourcePosition -= Long.BYTES;
            long value = (long) LONG_HANDLE.get(utf8, utf8Offset + sourcePosition);
            reverse.setLongUnchecked(destinationPosition, Long.reverseBytes(value));
            destinationPosition += Long.BYTES;
        }

        if (sourcePosition >= Integer.BYTES) {
            sourcePosition -= Integer.BYTES;
            int value = (int) INT_HANDLE.get(utf8, utf8Offset + sourcePosition);
            reverse.setIntUnchecked(destinationPosition, Integer.reverseBytes(value));
            destinationPosition += Integer.BYTES;
        }

        if (sourcePosition >= Short.BYTES) {
            sourcePosition -= Short.BYTES;
            short value = (short) SHORT_HANDLE.get(utf8, utf8Offset + sourcePosition);
            reverse.setShortUnchecked(destinationPosition, Short.reverseBytes(value));
            destinationPosition += Short.BYTES;
        }

        if (sourcePosition == 1) {
            reverse.setByteUnchecked(destinationPosition, utf8[utf8Offset]);
        }
        return reverse;
    }

    /**
     * Compares to UTF-8 sequences using UTF-16 big endian semantics.  This is
     * equivalent to the {@link java.lang.String#compareTo(String)}.
     * {@code java.lang.String}.
     *
     * Note: this method validates UTF-8 only for byte regions it decodes during
     * comparison. Invalid UTF-8 in unvisited suffix regions may not be detected.
     *
     * @throws InvalidUtf8Exception if invalid UTF-8 is encountered while decoding
     */
    public static int compareUtf16BE(Slice utf8Left, Slice utf8Right)
    {
        return compareUtf16BE(
                utf8Left.byteArray(), utf8Left.byteArrayOffset(), utf8Left.length(),
                utf8Right.byteArray(), utf8Right.byteArrayOffset(), utf8Right.length());
    }

    /**
     * Compares two UTF-8 byte array ranges using UTF-16 big endian semantics.
     *
     * Note: this method validates UTF-8 only for byte regions it decodes during
     * comparison. Invalid UTF-8 in unvisited suffix regions may not be detected.
     *
     * @throws InvalidUtf8Exception if invalid UTF-8 is encountered while decoding
     */
    public static int compareUtf16BE(byte[] utf8Left, int leftOffset, int leftLength, byte[] utf8Right, int rightOffset, int rightLength)
    {
        checkFromIndexSize(leftOffset, leftLength, utf8Left.length);
        checkFromIndexSize(rightOffset, rightLength, utf8Right.length);
        return compareUtf16BERaw(utf8Left, leftOffset, leftLength, utf8Right, rightOffset, rightLength);
    }

    private static int compareUtf16BERaw(byte[] utf8Left, int leftOffset, int leftLength, byte[] utf8Right, int rightOffset, int rightLength)
    {
        int offset = 0;
        int equalPrefixLength = Math.min(leftLength, rightLength);

        // Skip the common prefix found by a vectorized mismatch: when it is valid UTF-8 it holds the same code
        // points on both sides, so the comparison resumes at the code point holding the first difference.
        // Otherwise the loop below walks the prefix and reports the invalid sequence as before.
        // Short inputs are compared faster by the word loop alone.
        if (equalPrefixLength >= VECTOR_UTF8_THRESHOLD) {
            int mismatch = Arrays.mismatch(utf8Left, leftOffset, leftOffset + equalPrefixLength, utf8Right, rightOffset, rightOffset + equalPrefixLength);
            int prefix = mismatch < 0 ? equalPrefixLength : mismatch;
            if (prefix >= VECTOR_UTF8_THRESHOLD) {
                for (int i = 0; i < 3 && prefix < leftLength && isContinuationByte(utf8Left[leftOffset + prefix]); i++) {
                    prefix--;
                }
                if (isUtf8WithFallback(utf8Left, leftOffset, prefix)) {
                    offset = prefix;
                }
            }
        }

        int ascii64Limit = equalPrefixLength - Long.BYTES;
        int ascii32Limit = equalPrefixLength - Integer.BYTES;

        while (offset < leftLength) {
            while (offset <= ascii64Limit) {
                long leftLong = (long) LONG_HANDLE.get(utf8Left, leftOffset + offset);
                long rightLong = (long) LONG_HANDLE.get(utf8Right, rightOffset + offset);
                if ((((leftLong | rightLong) & TOP_MASK64) != 0) || leftLong != rightLong) {
                    break;
                }
                offset += Long.BYTES;
            }

            while (offset <= ascii32Limit) {
                int leftInt = (int) INT_HANDLE.get(utf8Left, leftOffset + offset);
                int rightInt = (int) INT_HANDLE.get(utf8Right, rightOffset + offset);
                if ((((leftInt | rightInt) & TOP_MASK32) != 0) || leftInt != rightInt) {
                    break;
                }
                offset += Integer.BYTES;
            }

            // chunk skipping can consume the full left range
            if (offset >= leftLength) {
                break;
            }

            // if there are no more right code points, right is less
            if (offset >= rightLength) {
                return 1; // left.compare(right) > 0
            }

            int leftByte = utf8Left[leftOffset + offset] & 0xFF;
            int rightByte = utf8Right[rightOffset + offset] & 0xFF;
            if ((leftByte | rightByte) < 0x80) {
                if (leftByte != rightByte) {
                    return Integer.compare(leftByte, rightByte);
                }
                offset++;
                continue;
            }

            if (leftByte == rightByte) {
                int leftCodePoint = tryGetCodePointAtRaw(utf8Left, leftOffset, leftLength, offset);
                if (leftCodePoint < 0) {
                    throw new InvalidUtf8Exception("Invalid UTF-8 sequence in utf8Left at " + offset);
                }

                int leftCodePointLength = lengthOfCodePoint(leftCodePoint);
                if (offset + leftCodePointLength <= rightLength && utf8SequencesEqual(utf8Left, leftOffset + offset, utf8Right, rightOffset + offset, leftCodePointLength)) {
                    offset += leftCodePointLength;
                    continue;
                }

                int rightCodePoint = tryGetCodePointAtRaw(utf8Right, rightOffset, rightLength, offset);
                if (rightCodePoint < 0) {
                    throw new InvalidUtf8Exception("Invalid UTF-8 sequence in utf8Right at " + offset);
                }

                int result = compareUtf16BE(leftCodePoint, rightCodePoint);
                if (result != 0) {
                    return result;
                }

                offset += leftCodePointLength;
                continue;
            }

            int leftCodePoint = tryGetCodePointAtRaw(utf8Left, leftOffset, leftLength, offset);
            if (leftCodePoint < 0) {
                throw new InvalidUtf8Exception("Invalid UTF-8 sequence in utf8Left at " + offset);
            }

            int rightCodePoint = tryGetCodePointAtRaw(utf8Right, rightOffset, rightLength, offset);
            if (rightCodePoint < 0) {
                throw new InvalidUtf8Exception("Invalid UTF-8 sequence in utf8Right at " + offset);
            }

            int result = compareUtf16BE(leftCodePoint, rightCodePoint);
            if (result != 0) {
                return result;
            }

            // the code points are the same and non-canonical sequences are not allowed,
            // so we advance a single offset through both sequences
            offset += lengthOfCodePoint(leftCodePoint);
        }

        // there are no more left code points, so if there are more right code points,
        // left is less
        if (offset < rightLength) {
            return -1; // left.compare(right) < 0
        }

        return 0;
    }

    private static boolean utf8SequencesEqual(byte[] left, int leftStart, byte[] right, int rightStart, int length)
    {
        switch (length) {
            case 1 -> {
                return left[leftStart] == right[rightStart];
            }
            case 2 -> {
                return (short) SHORT_HANDLE.get(left, leftStart) == (short) SHORT_HANDLE.get(right, rightStart);
            }
            case 3 -> {
                return (short) SHORT_HANDLE.get(left, leftStart) == (short) SHORT_HANDLE.get(right, rightStart) &&
                        left[leftStart + 2] == right[rightStart + 2];
            }
            case 4 -> {
                return (int) INT_HANDLE.get(left, leftStart) == (int) INT_HANDLE.get(right, rightStart);
            }
            default -> throw new IllegalArgumentException("Invalid UTF-8 sequence length: " + length);
        }
    }

    static int compareUtf16BE(int leftCodePoint, int rightCodePoint)
    {
        if (leftCodePoint < MIN_SUPPLEMENTARY_CODE_POINT) {
            if (rightCodePoint < MIN_SUPPLEMENTARY_CODE_POINT) {
                return Integer.compare(leftCodePoint, rightCodePoint);
            }
            else {
                // left simple, right complex
                return leftCodePoint < MIN_HIGH_SURROGATE_CODE_POINT ? -1 : 1;
            }
        }
        else {
            if (rightCodePoint >= MIN_SUPPLEMENTARY_CODE_POINT) {
                return Integer.compare(leftCodePoint, rightCodePoint);
            }
            else {
                // left complex, right simple
                return rightCodePoint < MIN_HIGH_SURROGATE_CODE_POINT ? 1 : -1;
            }
        }
    }

    /**
     * Converts slice to upper case code point by code point.  This method does
     * not perform locale-sensitive, context-sensitive, or one-to-many
     * mappings required for some languages.  Specifically, this will return
     * incorrect results for Lithuanian, Turkish, and Azeri.
     * <p>
     * Note: Invalid UTF-8 sequences are copied directly to the output.
     */
    public static Slice toUpperCase(Slice utf8)
    {
        return toUpperCase(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Converts byte array range to upper case code point by code point.
     */
    public static Slice toUpperCase(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return toUpperCaseAsciiOrCodePoints(utf8, offset, length);
    }

    /**
     * Converts slice to lower case code point by code point.  This method does
     * not perform locale-sensitive, context-sensitive, or one-to-many
     * mappings required for some languages.  Specifically, this will return
     * incorrect results for Lithuanian, Turkish, and Azeri.
     * <p>
     * Note: Invalid UTF-8 sequences are copied directly to the output.
     */
    public static Slice toLowerCase(Slice utf8)
    {
        return toLowerCase(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Converts byte array range to lower case code point by code point.
     */
    public static Slice toLowerCase(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return toLowerCaseAsciiOrCodePoints(utf8, offset, length);
    }

    /**
     * Converts slice to title case code point by code point. The first cased
     * code point of every whitespace-delimited word is title cased and the
     * remaining code points of the word are lower cased. This method does not
     * perform locale-sensitive, context-sensitive, or one-to-many mappings
     * required for some languages. Specifically, this will return incorrect
     * results for Lithuanian, Turkish, and Azeri.
     * <p>
     * Note: Invalid UTF-8 sequences are copied directly to the output and do
     * not start a new word.
     */
    public static Slice toTitleCase(Slice utf8)
    {
        return toTitleCase(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Converts byte array range to title case code point by code point.
     */
    public static Slice toTitleCase(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return toTitleCaseCodePoints(utf8, offset, length);
    }

    private static Slice translateCodePoints(byte[] utf8, int utf8Offset, int utf8Length, int position, Slice translatedUtf8, int translatedPosition, int[] codePointTranslationMap)
    {
        while (position < utf8Length) {
            int asciiStart = position;
            while (position < utf8Length) {
                int value = utf8[utf8Offset + position] & 0xFF;
                if (value >= 0x80 || codePointTranslationMap[value] != value) {
                    break;
                }
                position++;
            }

            if (position > asciiStart) {
                if (translatedUtf8 != null) {
                    int nextTranslatedPosition = translatedPosition + (position - asciiStart);
                    if (nextTranslatedPosition > utf8Length) {
                        translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                    }

                    translatedUtf8.setBytes(translatedPosition, utf8, utf8Offset + asciiStart, position - asciiStart);
                    translatedPosition = nextTranslatedPosition;
                }
                else if (position == utf8Length) {
                    return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
                }
            }

            if (position == utf8Length) {
                break;
            }

            int value = utf8[utf8Offset + position] & 0xFF;
            if (value < 0x80) {
                if (translatedUtf8 == null) {
                    translatedUtf8 = Slices.allocate(utf8Length);
                    translatedUtf8.setBytes(0, utf8, utf8Offset, position);
                    translatedPosition = position;
                }

                // Translate the whole run of ASCII bytes with plain stores: the lower and upper case
                // mappings of ASCII code points are ASCII, so every byte maps to exactly one byte
                int asciiEnd = position + 1;
                while (asciiEnd < utf8Length && utf8[utf8Offset + asciiEnd] >= 0) {
                    asciiEnd++;
                }
                int nextTranslatedPosition = translatedPosition + (asciiEnd - position);
                if (nextTranslatedPosition > translatedUtf8.length()) {
                    translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                }
                byte[] output = translatedUtf8.byteArray();
                int outputOffset = translatedUtf8.byteArrayOffset() + translatedPosition - position;
                for (; position < asciiEnd; position++) {
                    output[outputOffset + position] = (byte) codePointTranslationMap[utf8[utf8Offset + position]];
                }
                translatedPosition = nextTranslatedPosition;
                continue;
            }

            int codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position);
            if (codePoint >= 0) {
                int translatedCodePoint = codePointTranslationMap[codePoint];
                int codePointLength = lengthOfCodePoint(codePoint);

                if (translatedCodePoint == codePoint) {
                    if (translatedUtf8 != null) {
                        int nextTranslatedPosition = translatedPosition + codePointLength;
                        if (nextTranslatedPosition > utf8Length) {
                            translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                        }

                        copyUtf8SequenceUnsafe(utf8, utf8Offset, position, translatedUtf8, translatedPosition, codePointLength);
                        translatedPosition = nextTranslatedPosition;
                    }
                    position += codePointLength;
                    continue;
                }

                if (translatedUtf8 == null) {
                    translatedUtf8 = Slices.allocate(utf8Length);
                    translatedUtf8.setBytes(0, utf8, utf8Offset, position);
                    translatedPosition = position;
                }

                int nextTranslatedPosition = translatedPosition + lengthOfCodePoint(translatedCodePoint);
                if (nextTranslatedPosition > utf8Length) {
                    translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                }

                setCodePointAt(translatedCodePoint, translatedUtf8, translatedPosition);
                position += codePointLength;
                translatedPosition = nextTranslatedPosition;
            }
            else {
                int skipLength = -codePoint;

                if (translatedUtf8 != null) {
                    // grow slice if necessary
                    int nextTranslatedPosition = translatedPosition + skipLength;
                    if (nextTranslatedPosition > utf8Length) {
                        translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                    }

                    copyUtf8SequenceUnsafe(utf8, utf8Offset, position, translatedUtf8, translatedPosition, skipLength);
                    translatedPosition = nextTranslatedPosition;
                }
                position += skipLength;
            }
        }
        if (translatedUtf8 == null) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }
        return translatedUtf8.slice(0, translatedPosition);
    }

    private static Slice toUpperCaseAsciiOrCodePoints(byte[] utf8, int utf8Offset, int utf8Length)
    {
        // Find the first byte that is non-ASCII or an ASCII lowercase letter. Nothing before it
        // changes, so allocation (and the copy of that prefix) is deferred; an input that is already
        // upper case / has no letters returns the input wrapped, with no allocation.
        int position = firstAsciiUpperCaseChange(utf8, utf8Offset, utf8Length);

        if (position == utf8Length) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }
        if ((utf8[utf8Offset + position] & 0xFF) >= 0x80) {
            return translateCodePoints(utf8, utf8Offset, utf8Length, position, null, position, UpperCodePoints.TABLE);
        }

        Slice translated = Slices.allocate(utf8Length);
        byte[] output = translated.byteArray();
        System.arraycopy(utf8, utf8Offset, output, 0, position);

        if (HAS_VECTOR_API && utf8Length - position >= VECTOR_UTF8_THRESHOLD) {
            position = Utf8Vector.asciiToUpperCase(utf8, utf8Offset, output, position, utf8Length);
        }
        // Translate 8 ASCII bytes at a time with a branch-free SWAR kernel; fall back to the full
        // code point translator as soon as a non-ASCII byte appears.
        while (position <= utf8Length - Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
            if ((word & TOP_MASK64) != 0) {
                return translateCodePoints(utf8, utf8Offset, utf8Length, position, translated, position, UpperCodePoints.TABLE);
            }
            LONG_HANDLE.set(output, position, asciiWordToUpperCase(word));
            position += Long.BYTES;
        }
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value >= 0x80) {
                return translateCodePoints(utf8, utf8Offset, utf8Length, position, translated, position, UpperCodePoints.TABLE);
            }
            output[position] = (value >= 'a' && value <= 'z') ? (byte) (value - ('a' - 'A')) : (byte) value;
            position++;
        }

        return translated;
    }

    private static Slice toLowerCaseAsciiOrCodePoints(byte[] utf8, int utf8Offset, int utf8Length)
    {
        int position = firstAsciiLowerCaseChange(utf8, utf8Offset, utf8Length);

        if (position == utf8Length) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }
        if ((utf8[utf8Offset + position] & 0xFF) >= 0x80) {
            return translateCodePoints(utf8, utf8Offset, utf8Length, position, null, position, LowerCodePoints.TABLE);
        }

        Slice translated = Slices.allocate(utf8Length);
        byte[] output = translated.byteArray();
        System.arraycopy(utf8, utf8Offset, output, 0, position);

        if (HAS_VECTOR_API && utf8Length - position >= VECTOR_UTF8_THRESHOLD) {
            position = Utf8Vector.asciiToLowerCase(utf8, utf8Offset, output, position, utf8Length);
        }
        while (position <= utf8Length - Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
            if ((word & TOP_MASK64) != 0) {
                return translateCodePoints(utf8, utf8Offset, utf8Length, position, translated, position, LowerCodePoints.TABLE);
            }
            LONG_HANDLE.set(output, position, asciiWordToLowerCase(word));
            position += Long.BYTES;
        }
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value >= 0x80) {
                return translateCodePoints(utf8, utf8Offset, utf8Length, position, translated, position, LowerCodePoints.TABLE);
            }
            output[position] = (value >= 'A' && value <= 'Z') ? (byte) (value + ('a' - 'A')) : (byte) value;
            position++;
        }

        return translated;
    }

    // Index of the first byte that is non-ASCII or an ASCII lowercase letter, or utf8Length if none.
    private static int firstAsciiUpperCaseChange(byte[] utf8, int utf8Offset, int utf8Length)
    {
        int position = 0;
        if (utf8Length >= Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset);
            if ((word & TOP_MASK64) != 0) {
                return firstAsciiUpperCaseChangeTail(utf8, utf8Offset, utf8Length, 0);
            }
            long changed = asciiWordToUpperCase(word) ^ word;
            if (changed != 0) {
                return Long.numberOfTrailingZeros(changed) >>> 3;
            }
            if (HAS_VECTOR_API && utf8Length >= VECTOR_UTF8_THRESHOLD) {
                return Utf8Vector.firstAsciiUpperCaseChange(utf8, utf8Offset, utf8Length);
            }
            position = Long.BYTES;
        }
        while (position <= utf8Length - Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
            if ((word & TOP_MASK64) != 0) {
                break;
            }
            long changed = asciiWordToUpperCase(word) ^ word;
            if (changed != 0) {
                return position + (Long.numberOfTrailingZeros(changed) >>> 3);
            }
            position += Long.BYTES;
        }
        return firstAsciiUpperCaseChangeTail(utf8, utf8Offset, utf8Length, position);
    }

    private static int firstAsciiUpperCaseChangeTail(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value >= 0x80 || (value >= 'a' && value <= 'z')) {
                break;
            }
            position++;
        }
        return position;
    }

    // Index of the first byte that is non-ASCII or an ASCII uppercase letter, or utf8Length if none.
    private static int firstAsciiLowerCaseChange(byte[] utf8, int utf8Offset, int utf8Length)
    {
        int position = 0;
        if (utf8Length >= Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset);
            if ((word & TOP_MASK64) != 0) {
                return firstAsciiLowerCaseChangeTail(utf8, utf8Offset, utf8Length, 0);
            }
            long changed = asciiWordToLowerCase(word) ^ word;
            if (changed != 0) {
                return Long.numberOfTrailingZeros(changed) >>> 3;
            }
            if (HAS_VECTOR_API && utf8Length >= VECTOR_UTF8_THRESHOLD) {
                return Utf8Vector.firstAsciiLowerCaseChange(utf8, utf8Offset, utf8Length);
            }
            position = Long.BYTES;
        }
        while (position <= utf8Length - Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
            if ((word & TOP_MASK64) != 0) {
                break;
            }
            long changed = asciiWordToLowerCase(word) ^ word;
            if (changed != 0) {
                return position + (Long.numberOfTrailingZeros(changed) >>> 3);
            }
            position += Long.BYTES;
        }
        return firstAsciiLowerCaseChangeTail(utf8, utf8Offset, utf8Length, position);
    }

    private static int firstAsciiLowerCaseChangeTail(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value >= 0x80 || (value >= 'A' && value <= 'Z')) {
                break;
            }
            position++;
        }
        return position;
    }

    // Branch-free ASCII case folding for one 8-byte word. Caller guarantees no byte has bit 7 set.
    private static long asciiWordToUpperCase(long word)
    {
        // Subtract 0x20 from every byte in ['a','z'] (Hacker's Delight range test producing a 0x80
        // marker per in-range byte, shifted to 0x20).
        long inRange = (word + 0x1F1F1F1F1F1F1F1FL) & ~(word + 0x0505050505050505L) & TOP_MASK64;
        return word - (inRange >>> 2);
    }

    private static long asciiWordToLowerCase(long word)
    {
        // Add 0x20 to every byte in ['A','Z'].
        long inRange = (word + 0x3F3F3F3F3F3F3F3FL) & ~(word + 0x2525252525252525L) & TOP_MASK64;
        return word + (inRange >>> 2);
    }

    private static Slice toTitleCaseCodePoints(byte[] utf8, int utf8Offset, int utf8Length)
    {
        // Hoist the lookup tables to locals: initializing the holder classes triggers their
        // <clinit> exactly once, and the rest of the loop is then plain array access.
        boolean[] whitespace = WhitespaceCodePoints.TABLE;
        int[] title = TitleCodePoints.TABLE;
        int[] lower = LowerCodePoints.TABLE;
        // Output is allocated lazily on the first code point that changes; if nothing
        // changes the input buffer is returned wrapped, mirroring the upper/lower paths.
        Slice translatedUtf8 = null;
        int translatedPosition = 0;
        int position = 0;
        boolean wordStart = true;

        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;

            int codePoint;
            int codePointLength;
            boolean valid;
            if (value < 0x80) {
                codePoint = value;
                codePointLength = 1;
                valid = true;
            }
            else {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position);
                valid = codePoint >= 0;
                codePointLength = valid ? lengthOfCodePoint(codePoint) : -codePoint;
            }

            int translatedCodePoint;
            if (!valid) {
                // Invalid UTF-8 sequences are copied verbatim and do not start a new word.
                translatedCodePoint = codePoint;
            }
            else if (whitespace[codePoint]) {
                wordStart = true;
                translatedCodePoint = codePoint;
            }
            else {
                translatedCodePoint = wordStart ? title[codePoint] : lower[codePoint];
                wordStart = false;
            }

            if (translatedCodePoint == codePoint) {
                // No change: copy the original bytes when an output buffer already exists.
                if (translatedUtf8 != null) {
                    int nextTranslatedPosition = translatedPosition + codePointLength;
                    if (nextTranslatedPosition > utf8Length) {
                        translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
                    }

                    copyUtf8SequenceUnsafe(utf8, utf8Offset, position, translatedUtf8, translatedPosition, codePointLength);
                    translatedPosition = nextTranslatedPosition;
                }
                position += codePointLength;
                continue;
            }

            if (translatedUtf8 == null) {
                translatedUtf8 = Slices.allocate(utf8Length);
                translatedUtf8.setBytes(0, utf8, utf8Offset, position);
                translatedPosition = position;
            }

            int nextTranslatedPosition = translatedPosition + lengthOfCodePoint(translatedCodePoint);
            if (nextTranslatedPosition > utf8Length) {
                translatedUtf8 = Slices.ensureSize(translatedUtf8, nextTranslatedPosition);
            }

            setCodePointAt(translatedCodePoint, translatedUtf8, translatedPosition);
            position += codePointLength;
            translatedPosition = nextTranslatedPosition;
        }

        if (translatedUtf8 == null) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }
        return translatedUtf8.slice(0, translatedPosition);
    }

    private static void copyUtf8SequenceUnsafe(byte[] source, int sourceOffset, int sourcePosition, Slice destination, int destinationPosition, int length)
    {
        switch (length) {
            case 1 -> destination.setByteUnchecked(destinationPosition, source[sourceOffset + sourcePosition]);
            case 2 -> destination.setShortUnchecked(destinationPosition, (short) SHORT_HANDLE.get(source, sourceOffset + sourcePosition));
            case 3 -> {
                destination.setShortUnchecked(destinationPosition, (short) SHORT_HANDLE.get(source, sourceOffset + sourcePosition));
                destination.setByteUnchecked(destinationPosition + 2, source[sourceOffset + sourcePosition + 2]);
            }
            case 4 -> destination.setIntUnchecked(destinationPosition, (int) INT_HANDLE.get(source, sourceOffset + sourcePosition));
            case 5 -> {
                destination.setIntUnchecked(destinationPosition, (int) INT_HANDLE.get(source, sourceOffset + sourcePosition));
                destination.setByteUnchecked(destinationPosition + 4, source[sourceOffset + sourcePosition + 4]);
            }
            case 6 -> {
                destination.setIntUnchecked(destinationPosition, (int) INT_HANDLE.get(source, sourceOffset + sourcePosition));
                destination.setShortUnchecked(destinationPosition + 4, (short) SHORT_HANDLE.get(source, sourceOffset + sourcePosition + 4));
            }
            default -> throw new IllegalStateException("Invalid code point length " + length);
        }
    }

    /**
     * Removes all white space characters from the left side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice leftTrim(Slice utf8)
    {
        return leftTrim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Removes all white space characters from the left side of a byte array range.
     */
    public static Slice leftTrim(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int position = firstNonWhitespacePosition(utf8, offset, length);
        return Slices.wrappedBuffer(utf8, offset + position, length - position);
    }

    /**
     * Removes all {@code whiteSpaceCodePoints} from the left side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice leftTrim(Slice utf8, int[] whiteSpaceCodePoints)
    {
        return leftTrim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), whiteSpaceCodePoints);
    }

    /**
     * Removes all {@code whiteSpaceCodePoints} from the left side of a byte array range.
     */
    public static Slice leftTrim(byte[] utf8, int offset, int length, int[] whiteSpaceCodePoints)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int position = firstNonMatchPosition(utf8, offset, length, whiteSpaceCodePoints);
        return Slices.wrappedBuffer(utf8, offset + position, length - position);
    }

    private static int firstNonWhitespacePosition(byte[] utf8, int utf8Offset, int utf8Length)
    {
        boolean[] whitespace = WhitespaceCodePoints.TABLE;
        int position = 0;
        boolean asciiRun = false;
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value < 0x80) {
                if (!whitespace[value]) {
                    break;
                }
                position++;
                // Skip a run of ASCII white space a word at a time, once two white space bytes in a row show
                // a run: single ASCII white space between multibyte white space would fail the word test
                while (asciiRun && position <= utf8Length - Long.BYTES) {
                    long nonWhitespace = asciiNonWhitespaceBytes((long) LONG_HANDLE.get(utf8, utf8Offset + position));
                    if (nonWhitespace != 0) {
                        position += Long.numberOfTrailingZeros(nonWhitespace) >>> 3;
                        break;
                    }
                    position += Long.BYTES;
                }
                asciiRun = true;
                continue;
            }

            int codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position);
            if (codePoint < 0 || !whitespace[codePoint]) {
                break;
            }
            asciiRun = false;

            position += lengthOfCodePoint(codePoint);
        }
        return position;
    }

    /**
     * Returns the top bit of every byte of the word that is not ASCII white space
     * (U+0009..U+000D and U+001C..U+0020, as {@link Character#isWhitespace}); non-ASCII bytes are flagged too.
     */
    private static long asciiNonWhitespaceBytes(long word)
    {
        // Per byte range tests on the low 7 bits: adding 0x80 - low sets the top bit when the byte is >= low
        long ascii = word & ~TOP_MASK64;
        long tabToCarriageReturn = (ascii + 0x7777_7777_7777_7777L) & ~(ascii + 0x7272_7272_7272_7272L);
        long fileSeparatorToSpace = (ascii + 0x6464_6464_6464_6464L) & ~(ascii + 0x5F5F_5F5F_5F5F_5F5FL);
        return ~((tabToCarriageReturn | fileSeparatorToSpace) & ~word) & TOP_MASK64;
    }

    // This function mirrors firstNonWhitespacePosition but uses a caller-provided match set.
    private static int firstNonMatchPosition(byte[] utf8, int utf8Offset, int utf8Length, int[] codePointsToMatch)
    {
        long asciiMatchMaskLow = asciiMatchMaskLow(codePointsToMatch);
        long asciiMatchMaskHigh = asciiMatchMaskHigh(codePointsToMatch);

        int position = 0;
        while (position < utf8Length) {
            int value = utf8[utf8Offset + position] & 0xFF;
            if (value < 0x80) {
                if (!matches(value, codePointsToMatch, asciiMatchMaskLow, asciiMatchMaskHigh)) {
                    break;
                }
                position++;
                continue;
            }

            int codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position);
            if (codePoint < 0 || !matches(codePoint, codePointsToMatch, asciiMatchMaskLow, asciiMatchMaskHigh)) {
                break;
            }

            position += lengthOfCodePoint(codePoint);
        }
        return position;
    }

    /**
     * Removes all white space characters from the right side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice rightTrim(Slice utf8)
    {
        return rightTrim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Removes all white space characters from the right side of a byte array range.
     */
    public static Slice rightTrim(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int position = lastNonWhitespacePosition(utf8, offset, length, 0);
        return Slices.wrappedBuffer(utf8, offset, position);
    }

    /**
     * Removes all white {@code whiteSpaceCodePoints} from the right side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice rightTrim(Slice utf8, int[] whiteSpaceCodePoints)
    {
        return rightTrim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), whiteSpaceCodePoints);
    }

    /**
     * Removes all {@code whiteSpaceCodePoints} from the right side of a byte array range.
     */
    public static Slice rightTrim(byte[] utf8, int offset, int length, int[] whiteSpaceCodePoints)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int position = lastNonMatchPosition(utf8, offset, length, 0, whiteSpaceCodePoints);
        return Slices.wrappedBuffer(utf8, offset, position);
    }

    private static boolean matches(int codePoint, int[] codePoints, long asciiMatchMaskLow, long asciiMatchMaskHigh)
    {
        if (codePoint < Long.SIZE) {
            return ((asciiMatchMaskLow >>> codePoint) & 1) == 1;
        }
        if (codePoint < (Long.SIZE * 2)) {
            return ((asciiMatchMaskHigh >>> (codePoint - Long.SIZE)) & 1) == 1;
        }

        for (int codePointToTrim : codePoints) {
            if (codePoint == codePointToTrim) {
                return true;
            }
        }
        return false;
    }

    private static long asciiMatchMaskLow(int[] codePoints)
    {
        long asciiMatchMaskLow = 0;
        for (int codePoint : codePoints) {
            if (codePoint < Long.SIZE) {
                asciiMatchMaskLow |= (1L << codePoint);
            }
        }
        return asciiMatchMaskLow;
    }

    private static long asciiMatchMaskHigh(int[] codePoints)
    {
        long asciiMatchMaskHigh = 0;
        for (int codePoint : codePoints) {
            if (codePoint >= Long.SIZE && codePoint < (Long.SIZE * 2)) {
                asciiMatchMaskHigh |= (1L << (codePoint - Long.SIZE));
            }
        }
        return asciiMatchMaskHigh;
    }

    private static int lastNonWhitespacePosition(byte[] utf8, int utf8Offset, int utf8Length, int minPosition)
    {
        boolean[] whitespace = WhitespaceCodePoints.TABLE;
        int position = utf8Length;
        boolean asciiRun = false;
        while (minPosition < position) {
            int value = utf8[utf8Offset + position - 1] & 0xFF;
            if (value < 0x80) {
                if (!whitespace[value]) {
                    break;
                }
                position--;
                // Skip a run of ASCII white space a word at a time, once two white space bytes in a row show a run
                while (asciiRun && position - Long.BYTES >= minPosition) {
                    long nonWhitespace = asciiNonWhitespaceBytes((long) LONG_HANDLE.get(utf8, utf8Offset + position - Long.BYTES));
                    if (nonWhitespace != 0) {
                        position -= Long.numberOfLeadingZeros(nonWhitespace) >>> 3;
                        break;
                    }
                    position -= Long.BYTES;
                }
                asciiRun = true;
                continue;
            }

            // decode the code point before position if possible
            int codePoint;
            int codePointLength;
            if (minPosition <= position - 2 && !isContinuationByte(utf8[utf8Offset + position - 2])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 2);
                codePointLength = 2;
            }
            else if (minPosition <= position - 3 && !isContinuationByte(utf8[utf8Offset + position - 3])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 3);
                codePointLength = 3;
            }
            else if (minPosition <= position - 4 && !isContinuationByte(utf8[utf8Offset + position - 4])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 4);
                codePointLength = 4;
            }
            else {
                break;
            }
            if (codePoint < 0 || codePointLength != lengthOfCodePoint(codePoint)) {
                break;
            }
            if (!whitespace[codePoint]) {
                break;
            }
            position -= codePointLength;
            asciiRun = false;
        }
        return position;
    }

    // This function mirrors lastNonWhitespacePosition but uses a caller-provided match set.
    private static int lastNonMatchPosition(byte[] utf8, int utf8Offset, int utf8Length, int minPosition, int[] codePointsToMatch)
    {
        long asciiMatchMaskLow = asciiMatchMaskLow(codePointsToMatch);
        long asciiMatchMaskHigh = asciiMatchMaskHigh(codePointsToMatch);

        int position = utf8Length;
        while (position > minPosition) {
            int value = utf8[utf8Offset + position - 1] & 0xFF;
            if (value < 0x80) {
                if (!matches(value, codePointsToMatch, asciiMatchMaskLow, asciiMatchMaskHigh)) {
                    break;
                }
                position--;
                continue;
            }

            // decode the code point before position if possible
            int codePoint;
            int codePointLength;
            if (minPosition <= position - 2 && !isContinuationByte(utf8[utf8Offset + position - 2])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 2);
                codePointLength = 2;
            }
            else if (minPosition <= position - 3 && !isContinuationByte(utf8[utf8Offset + position - 3])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 3);
                codePointLength = 3;
            }
            else if (minPosition <= position - 4 && !isContinuationByte(utf8[utf8Offset + position - 4])) {
                codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 4);
                codePointLength = 4;
            }
            else {
                break;
            }
            if (codePoint < 0 || codePointLength != lengthOfCodePoint(codePoint)) {
                break;
            }
            if (!matches(codePoint, codePointsToMatch, asciiMatchMaskLow, asciiMatchMaskHigh)) {
                break;
            }
            position -= codePointLength;
        }
        return position;
    }

    /**
     * Removes all white space characters from the left and right side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice trim(Slice utf8)
    {
        return trim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Removes all white space characters from the left and right side of a byte array range.
     */
    public static Slice trim(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int start = firstNonWhitespacePosition(utf8, offset, length);
        int end = lastNonWhitespacePosition(utf8, offset, length, start);
        return Slices.wrappedBuffer(utf8, offset + start, end - start);
    }

    /**
     * Removes all white {@code whiteSpaceCodePoints} from the left and right side of the string.
     * <p>
     * Note: Invalid UTF-8 sequences are not trimmed.
     */
    public static Slice trim(Slice utf8, int[] whiteSpaceCodePoints)
    {
        return trim(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), whiteSpaceCodePoints);
    }

    /**
     * Removes all {@code whiteSpaceCodePoints} from the left and right side of a byte array range.
     */
    public static Slice trim(byte[] utf8, int offset, int length, int[] whiteSpaceCodePoints)
    {
        checkFromIndexSize(offset, length, utf8.length);
        int start = firstNonMatchPosition(utf8, offset, length, whiteSpaceCodePoints);
        int end = lastNonMatchPosition(utf8, offset, length, start, whiteSpaceCodePoints);
        return Slices.wrappedBuffer(utf8, offset + start, end - start);
    }

    public static Slice fixInvalidUtf8(Slice slice)
    {
        return fixInvalidUtf8(slice, OptionalInt.of(REPLACEMENT_CODE_POINT));
    }

    public static Slice fixInvalidUtf8(byte[] utf8, int offset, int length)
    {
        return fixInvalidUtf8(utf8, offset, length, OptionalInt.of(REPLACEMENT_CODE_POINT));
    }

    public static Slice fixInvalidUtf8(Slice slice, OptionalInt replacementCodePoint)
    {
        if (isAscii(slice)) {
            return slice;
        }
        return fixInvalidUtf8(slice.byteArray(), slice.byteArrayOffset(), slice.length(), replacementCodePoint);
    }

    public static Slice fixInvalidUtf8(byte[] utf8, int offset, int length, OptionalInt replacementCodePoint)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return fixInvalidUtf8Raw(utf8, offset, length, replacementCodePoint);
    }

    private static Slice fixInvalidUtf8Raw(byte[] utf8, int utf8Offset, int utf8Length, OptionalInt replacementCodePoint)
    {
        if (isAsciiRaw(utf8, utf8Offset, utf8Length)) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }

        int replacementCodePointValue = -1;
        int replacementCodePointLength = 0;
        if (replacementCodePoint.isPresent()) {
            replacementCodePointValue = replacementCodePoint.getAsInt();
            replacementCodePointLength = lengthOfCodePoint(replacementCodePointValue);
        }

        // Valid input is returned as is: validating once is much cheaper than decoding every code point
        if (isUtf8WithFallback(utf8, utf8Offset, utf8Length)) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }

        int dataPosition = 0;
        int utf8Position = 0;
        Slice output = null;
        while (dataPosition < utf8Length) {
            int codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, dataPosition);
            if (codePoint >= 0) {
                int codePointLength = lengthOfCodePoint(codePoint);
                if (output != null) {
                    int nextUtf8Position = utf8Position + codePointLength;
                    output = Slices.ensureSize(output, nextUtf8Position);
                    copyUtf8SequenceUnsafe(utf8, utf8Offset, dataPosition, output, utf8Position, codePointLength);
                    utf8Position = nextUtf8Position;
                }
                dataPosition += codePointLength;
            }
            else {
                if (output == null) {
                    output = Slices.allocate(utf8Length);
                    output.setBytes(0, utf8, utf8Offset, dataPosition);
                    utf8Position = dataPosition;
                }

                // negative number carries the number of invalid bytes
                dataPosition += (-codePoint);
                if (replacementCodePointValue < 0) {
                    continue;
                }
                output = Slices.ensureSize(output, utf8Position + replacementCodePointLength);
                utf8Position += setCodePointAt(replacementCodePointValue, output, utf8Position);
            }
        }

        if (output == null) {
            return Slices.wrappedBuffer(utf8, utf8Offset, utf8Length);
        }
        return output.slice(0, utf8Position);
    }

    /**
     * Tries to get the UTF-8 encoded code point at the {@code position}.  A positive
     * return value means the UTF-8 sequence at the position is valid, and the result
     * is the code point.  A negative return value means the UTF-8 sequence at the
     * position is invalid, and the length of the invalid sequence is the absolute
     * value of the result.
     *
     * @return the code point or negative the number of bytes in the invalid UTF-8 sequence.
     */
    public static int tryGetCodePointAt(Slice utf8, int position)
    {
        return tryGetCodePointAt(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Tries to get the UTF-8 encoded code point at {@code position} within a UTF-8 slice range.
     * {@code position} is relative to {@code offset} (in {@code [0, length)}).
     *
     * @return the code point or negative the number of bytes in the invalid UTF-8 sequence.
     */
    public static int tryGetCodePointAt(Slice utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return tryGetCodePointAt(utf8.byteArray(), utf8.byteArrayOffset() + offset, length, position);
    }

    /**
     * Tries to get the UTF-8 encoded code point at {@code position} in the byte array range.
     *
     * @return the code point or negative the number of bytes in the invalid UTF-8 sequence.
     */
    public static int tryGetCodePointAt(byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkIndex(position, length);
        return tryGetCodePointAtRaw(utf8, offset, length, position);
    }

    private static int tryGetCodePointAtRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        // Fast path for ASCII (0xxx_xxxx), which is a signed byte >= 0. Keeping this method tiny
        // (well under HotSpot's inlining limits) lets the common ASCII case inline into hot
        // per-code-point loops; the multi-byte handling is split into separate methods, and the
        // large part of it (tryGetOtherMultibyteCodePointAtRaw) never blocks inlining of this one.
        byte firstByte = utf8[utf8Offset + position];
        if (firstByte >= 0) {
            return firstByte;
        }
        return tryGetMultibyteCodePointAtRaw(utf8, utf8Offset, utf8Length, position, firstByte);
    }

    private static int tryGetMultibyteCodePointAtRaw(byte[] utf8, int utf8Offset, int utf8Length, int position, byte firstByte)
    {
        // A valid sequence with four bytes left in the range is decoded from one 32 bit load. This part is
        // small enough to be inlined into per-code-point loops; everything else, including how many
        // bytes of an invalid sequence to skip, is left to the out of line method below.
        if (position + 4 <= utf8Length) {
            int codePoint = decodeValidSequence((int) INT_HANDLE.get(utf8, utf8Offset + position));
            if (codePoint >= 0) {
                return codePoint;
            }
        }
        return tryGetOtherMultibyteCodePointAtRaw(utf8, utf8Offset, utf8Length, position, firstByte);
    }

    /**
     * Decodes the sequence at the low end of a little endian word, or returns -1 if it is not a valid one.
     */
    private static int decodeValidSequence(int word)
    {
        int startByte = word & 0xFF;
        if (startByte < 0xE0) {
            // 110x_xxxx 10xx_xxxx
            if (startByte >= 0xC0 && (word & 0xC000) == 0x8000) {
                int codePoint = ((word & 0x1F) << 6) | ((word >>> 8) & 0x3F);
                if (codePoint >= 0x80) {
                    return codePoint;
                }
            }
        }
        else if (startByte < 0xF0) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            if ((word & 0xC0C000) == 0x808000) {
                int codePoint = ((word & 0x0F) << 12) | (((word >>> 8) & 0x3F) << 6) | ((word >>> 16) & 0x3F);
                if (codePoint >= 0x800 && (codePoint < MIN_SURROGATE || codePoint > MAX_SURROGATE)) {
                    return codePoint;
                }
            }
        }
        else if (startByte < 0xF8) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            if ((word & 0xC0C0C000) == 0x80808000) {
                int codePoint = ((word & 0x07) << 18) | (((word >>> 8) & 0x3F) << 12) | (((word >>> 16) & 0x3F) << 6) | (word >>> 24 & 0x3F);
                if (codePoint >= 0x1_0000 && codePoint < 0x11_0000) {
                    return codePoint;
                }
            }
        }
        return -1;
    }

    private static int tryGetOtherMultibyteCodePointAtRaw(byte[] utf8, int utf8Offset, int utf8Length, int position, byte firstByte)
    {
        int length = lengthOfCodePointFromStartByteSafe(firstByte);
        if (length < 0) {
            return length;
        }

        //
        // Process second byte
        if (position + 1 >= utf8Length) {
            return -1;
        }

        byte secondByte = utf8[utf8Offset + position + 1];
        if (!isContinuationByte(secondByte)) {
            return -1;
        }

        if (length == 2) {
            // 110x_xxxx 10xx_xxxx
            int codePoint = ((firstByte & 0b0001_1111) << 6) |
                    (secondByte & 0b0011_1111);
            // fail if overlong encoding
            return codePoint < 0x80 ? -2 : codePoint;
        }

        //
        // Process third byte
        if (position + 2 >= utf8Length) {
            return -2;
        }

        byte thirdByte = utf8[utf8Offset + position + 2];
        if (!isContinuationByte(thirdByte)) {
            return -2;
        }

        if (length == 3) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            int codePoint = ((firstByte & 0b0000_1111) << 12) |
                    ((secondByte & 0b0011_1111) << 6) |
                    (thirdByte & 0b0011_1111);

            // surrogates are invalid
            if (MIN_SURROGATE <= codePoint && codePoint <= MAX_SURROGATE) {
                return -3;
            }
            // fail if overlong encoding
            return codePoint < 0x800 ? -3 : codePoint;
        }

        //
        // Process forth byte
        if (position + 3 >= utf8Length) {
            return -3;
        }

        byte forthByte = utf8[utf8Offset + position + 3];
        if (!isContinuationByte(forthByte)) {
            return -3;
        }

        if (length == 4) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            int codePoint = ((firstByte & 0b0000_0111) << 18) |
                    ((secondByte & 0b0011_1111) << 12) |
                    ((thirdByte & 0b0011_1111) << 6) |
                    (forthByte & 0b0011_1111);
            // fail if overlong encoding or above upper bound of Unicode
            if (codePoint < 0x11_0000 && codePoint >= 0x1_0000) {
                return codePoint;
            }
            return -4;
        }

        //
        // Process fifth byte
        if (position + 4 >= utf8Length) {
            return -4;
        }

        byte fifthByte = utf8[utf8Offset + position + 4];
        if (!isContinuationByte(fifthByte)) {
            return -4;
        }

        if (length == 5) {
            // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
            return -5;
        }

        //
        // Process sixth byte
        if (position + 5 >= utf8Length) {
            return -5;
        }

        byte sixthByte = utf8[utf8Offset + position + 5];
        if (!isContinuationByte(sixthByte)) {
            return -5;
        }

        if (length == 6) {
            // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
            return -6;
        }

        // for longer sequence, which can't happen
        return -1;
    }

    private static int lengthOfCodePointFromStartByteSafe(byte startByte)
    {
        int unsignedStartByte = startByte & 0xFF;
        if (unsignedStartByte < 0b1000_0000) {
            // normal ASCII
            // 0xxx_xxxx
            return 1;
        }
        if (unsignedStartByte < 0b1100_0000) {
            // illegal bytes
            // 10xx_xxxx
            return -1;
        }
        if (unsignedStartByte < 0b1110_0000) {
            // 110x_xxxx 10xx_xxxx
            return 2;
        }
        if (unsignedStartByte < 0b1111_0000) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            return 3;
        }
        if (unsignedStartByte < 0b1111_1000) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            return 4;
        }
        if (unsignedStartByte < 0b1111_1100) {
            // 1111_10xx 10xx_xxxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            return 5;
        }
        if (unsignedStartByte < 0b1111_1110) {
            // 1111_110x 10xx_xxxx 10xx_xxxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            return 6;
        }
        return -1;
    }

    /**
     * Finds the index of the first byte of the code point at a position, or
     * {@code -1} if the position is not within the slice.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int offsetOfCodePoint(Slice utf8, int codePointCount)
    {
        return offsetOfCodePoint(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), 0, codePointCount);
    }

    /**
     * Finds the index of the first byte of the code point at a position within
     * a UTF-8 byte array range, or {@code -1} if the position is not within the range.
     */
    public static int offsetOfCodePoint(byte[] utf8, int offset, int length, int codePointCount)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return offsetOfCodePointRaw(utf8, offset, length, 0, codePointCount);
    }

    /**
     * Starting from {@code position} bytes in {@code utf8}, finds the
     * index of the first byte of the code point {@code codePointCount}
     * in the slice.  If the slice does not contain
     * {@code codePointCount} code points after {@code position}, {@code -1}
     * is returned.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int offsetOfCodePoint(Slice utf8, int position, int codePointCount)
    {
        return offsetOfCodePoint(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position, codePointCount);
    }

    /**
     * Starting from {@code position} bytes in a UTF-8 byte array range, finds the
     * index of the first byte of the code point {@code codePointCount} in the range.
     * Returned position is relative to the provided range.
     */
    public static int offsetOfCodePoint(byte[] utf8, int offset, int length, int position, int codePointCount)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return offsetOfCodePointRaw(utf8, offset, length, position, codePointCount);
    }

    private static int offsetOfCodePointRaw(byte[] utf8, int utf8Offset, int utf8Length, int position, int codePointCount)
    {
        // allow position to be at the end of the slice
        checkIndex(position, utf8Length + 1);

        // Quick exit if we are sure that the position is after the end
        if (utf8Length - position <= codePointCount) {
            return -1;
        }
        if (codePointCount == 0) {
            return position;
        }

        int correctIndex = codePointCount + position;
        if (HAS_VECTOR_API && codePointCount >= 16) {
            long state = Utf8Vector.advanceCodePoints(utf8, utf8Offset, utf8Length, position, correctIndex);
            position = (int) state;
            correctIndex = (int) (state >>> 32);
        }
        // Length rounded to 8 bytes
        int length8 = (utf8Length & 0x7FFF_FFF8) - 8;
        // process 8 bytes at a time
        // at most this can find 8 code points (if they are all US_ASCII), so this
        // is only called if there are at least 8 more code points needed
        while (position < length8 && correctIndex >= position + 8) {
            // Count bytes which are NOT the start of a code point
            correctIndex += countContinuationBytes((long) LONG_HANDLE.get(utf8, utf8Offset + position));

            position += 8;
        }
        // Length rounded to 4 bytes
        int length4 = (utf8Length & 0x7FFF_FFFC) - 4;
        // While we have enough bytes left, and we need at least 4 characters process 4 bytes at once
        while (position < length4 && correctIndex >= position + 4) {
            // Count bytes which are NOT the start of a code point
            correctIndex += countContinuationBytes((int) INT_HANDLE.get(utf8, utf8Offset + position));

            position += 4;
        }
        // Do the rest one by one, always check the last byte to find the end of the code point
        while (position < utf8Length) {
            // Count bytes which are NOT the start of a code point
            correctIndex += countContinuationBytes(utf8[utf8Offset + position]);
            if (position == correctIndex) {
                break;
            }

            position++;
        }

        if (position == correctIndex && correctIndex < utf8Length) {
            return correctIndex;
        }
        return -1;
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int lengthOfCodePoint(Slice utf8, int position)
    {
        return lengthOfCodePoint(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}
     * within a UTF-8 slice range. {@code position} is relative to {@code offset}
     * (in {@code [0, length)}).
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int lengthOfCodePoint(Slice utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return lengthOfCodePoint(utf8.byteArray(), utf8.byteArrayOffset() + offset, length, position);
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}
     * within a UTF-8 byte array range.
     */
    public static int lengthOfCodePoint(byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkIndex(position, length);
        return lengthOfCodePointRaw(utf8, offset, length, position);
    }

    private static int lengthOfCodePointRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        return lengthOfCodePointFromStartByte(utf8[utf8Offset + position]);
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}.
     * <p>
     * Truncated UTF-8 sequences, 5 and 6 byte sequences, and invalid code points
     * are handled by this method without throwing an exception.
     */
    public static int lengthOfCodePointSafe(Slice utf8, int position)
    {
        return lengthOfCodePointSafe(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}
     * within a UTF-8 slice range. {@code position} is relative to {@code offset}
     * (in {@code [0, length)}). Invalid encodings are handled safely.
     */
    public static int lengthOfCodePointSafe(Slice utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return lengthOfCodePointSafe(utf8.byteArray(), utf8.byteArrayOffset() + offset, length, position);
    }

    /**
     * Gets the UTF-8 sequence length of the code point at {@code position}
     * within a UTF-8 byte array range. Invalid encodings are handled safely.
     */
    public static int lengthOfCodePointSafe(byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkIndex(position, length);
        return lengthOfCodePointSafeRaw(utf8, offset, length, position);
    }

    private static int lengthOfCodePointSafeRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        // Keep the ASCII case tiny so that it inlines into per-code-point loops
        byte startByte = utf8[utf8Offset + position];
        if (startByte >= 0) {
            return 1;
        }
        return lengthOfMultibyteCodePointSafeRaw(utf8, utf8Offset, utf8Length, position);
    }

    private static int lengthOfMultibyteCodePointSafeRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        // A sequence whose continuation bytes have the 10xx_xxxx pattern, with four bytes left in the range,
        // is measured from one 32 bit load (overlong and surrogate shapes included); this part is small
        // enough to inline too. Everything else takes the checks of the out of line method below.
        if (position + 4 <= utf8Length) {
            int word = (int) INT_HANDLE.get(utf8, utf8Offset + position);
            int unsignedStartByte = word & 0xFF;
            if (unsignedStartByte >= 0xC0) {
                if (unsignedStartByte < 0xE0) {
                    if ((word & 0xC000) == 0x8000) {
                        return 2;
                    }
                }
                else if (unsignedStartByte < 0xF0) {
                    if ((word & 0xC0C000) == 0x808000) {
                        return 3;
                    }
                }
                else if (unsignedStartByte < 0xF8 && (word & 0xC0C0C000) == 0x80808000) {
                    return 4;
                }
            }
        }
        return lengthOfCodePointSafeSlowRaw(utf8, utf8Offset, utf8Length, position);
    }

    private static int lengthOfCodePointSafeSlowRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        int length = lengthOfCodePointFromStartByteSafe(utf8[utf8Offset + position]);
        if (length < 0) {
            return -length;
        }

        if (length == 1 || position + 1 >= utf8Length || !isContinuationByte(utf8[utf8Offset + position + 1])) {
            return 1;
        }

        if (length == 2 || position + 2 >= utf8Length || !isContinuationByte(utf8[utf8Offset + position + 2])) {
            return 2;
        }

        if (length == 3 || position + 3 >= utf8Length || !isContinuationByte(utf8[utf8Offset + position + 3])) {
            return 3;
        }

        if (length == 4 || position + 4 >= utf8Length || !isContinuationByte(utf8[utf8Offset + position + 4])) {
            return 4;
        }

        if (length == 5 || position + 5 >= utf8Length || !isContinuationByte(utf8[utf8Offset + position + 5])) {
            return 5;
        }

        if (length == 6) {
            return 6;
        }

        return 1;
    }

    /**
     * Gets the UTF-8 sequence length of the code point.
     *
     * @throws InvalidCodePointException if code point is not within a valid range
     */
    public static int lengthOfCodePoint(int codePoint)
    {
        if (codePoint < 0) {
            throw new InvalidCodePointException(codePoint);
        }
        if (codePoint < 0x80) {
            // normal ASCII
            // 0xxx_xxxx
            return 1;
        }
        if (codePoint < 0x800) {
            return 2;
        }
        if (codePoint < 0x1_0000) {
            return 3;
        }
        if (codePoint < 0x11_0000) {
            return 4;
        }
        // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
        throw new InvalidCodePointException(codePoint);
    }

    /**
     * Gets the UTF-8 sequence length using the sequence start byte.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int lengthOfCodePointFromStartByte(byte startByte)
    {
        int unsignedStartByte = startByte & 0xFF;
        if (unsignedStartByte < 0x80) {
            // normal ASCII
            // 0xxx_xxxx
            return 1;
        }
        if (unsignedStartByte < 0xc0) {
            // illegal bytes
            // 10xx_xxxx
            throw new InvalidUtf8Exception("Illegal start 0x" + toHexString(unsignedStartByte).toUpperCase() + " of code point");
        }
        if (unsignedStartByte < 0xe0) {
            // 110x_xxxx 10xx_xxxx
            return 2;
        }
        if (unsignedStartByte < 0xf0) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            return 3;
        }
        if (unsignedStartByte < 0xf8) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            return 4;
        }
        // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
        throw new InvalidUtf8Exception("Illegal start 0x" + toHexString(unsignedStartByte).toUpperCase() + " of code point");
    }

    /**
     * Gets the UTF-8 encoded code point at the {@code position}.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int getCodePointAt(Slice utf8, int position)
    {
        return getCodePointAt(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Gets the UTF-8 encoded code point at {@code position} within a UTF-8 slice range.
     * {@code position} is relative to {@code offset} (in {@code [0, length)}).
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int getCodePointAt(Slice utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return getCodePointAt(utf8.byteArray(), utf8.byteArrayOffset() + offset, length, position);
    }

    /**
     * Gets the UTF-8 encoded code point at {@code position} within a UTF-8 byte array range.
     */
    public static int getCodePointAt(byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkIndex(position, length);
        return getCodePointAtRaw(utf8, offset, length, position);
    }

    private static int getCodePointAtRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        int unsignedStartByte = utf8[utf8Offset + position] & 0xFF;
        if (unsignedStartByte < 0x80) {
            // normal ASCII
            // 0xxx_xxxx
            return unsignedStartByte;
        }
        if (unsignedStartByte < 0xc0) {
            // illegal bytes
            // 10xx_xxxx
            throw new InvalidUtf8Exception("Illegal start 0x" + toHexString(unsignedStartByte).toUpperCase() + " of code point");
        }
        if (unsignedStartByte < 0xe0) {
            // 110x_xxxx 10xx_xxxx
            if (position + 1 >= utf8Length) {
                throw new InvalidUtf8Exception("UTF-8 sequence truncated");
            }
            return ((unsignedStartByte & 0b0001_1111) << 6) |
                    (utf8[utf8Offset + position + 1] & 0b0011_1111);
        }
        if (unsignedStartByte < 0xf0) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            if (position + 2 >= utf8Length) {
                throw new InvalidUtf8Exception("UTF-8 sequence truncated");
            }
            return ((unsignedStartByte & 0b0000_1111) << 12) |
                    ((utf8[utf8Offset + position + 1] & 0b0011_1111) << 6) |
                    (utf8[utf8Offset + position + 2] & 0b0011_1111);
        }
        if (unsignedStartByte < 0xf8) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            if (position + 3 >= utf8Length) {
                throw new InvalidUtf8Exception("UTF-8 sequence truncated");
            }
            return ((unsignedStartByte & 0b0000_0111) << 18) |
                    ((utf8[utf8Offset + position + 1] & 0b0011_1111) << 12) |
                    ((utf8[utf8Offset + position + 2] & 0b0011_1111) << 6) |
                    (utf8[utf8Offset + position + 3] & 0b0011_1111);
        }
        // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
        throw new InvalidUtf8Exception("Illegal start 0x" + toHexString(unsignedStartByte).toUpperCase() + " of code point");
    }

    /**
     * Gets the UTF-8 encoded code point before the {@code position}.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int getCodePointBefore(Slice utf8, int position)
    {
        return getCodePointBefore(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Gets the UTF-8 encoded code point before {@code position} within a UTF-8 slice range.
     * {@code position} is relative to {@code offset} (in {@code [1, length]}).
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static int getCodePointBefore(Slice utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length());
        return getCodePointBefore(utf8.byteArray(), utf8.byteArrayOffset() + offset, length, position);
    }

    /**
     * Gets the UTF-8 encoded code point before {@code position} within a UTF-8 byte array range.
     */
    public static int getCodePointBefore(byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkFromIndexSize(position - 1, 1, length);
        return getCodePointBeforeRaw(utf8, offset, length, position);
    }

    private static int getCodePointBeforeRaw(byte[] utf8, int utf8Offset, int utf8Length, int position)
    {
        byte unsignedByte = utf8[utf8Offset + position - 1];
        if (!isContinuationByte(unsignedByte)) {
            return unsignedByte & 0xFF;
        }
        if (position < 2) {
            throw new InvalidUtf8Exception("UTF-8 is not well formed");
        }
        if (!isContinuationByte(utf8[utf8Offset + position - 2])) {
            return getCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 2);
        }
        if (position < 3) {
            throw new InvalidUtf8Exception("UTF-8 is not well formed");
        }
        if (!isContinuationByte(utf8[utf8Offset + position - 3])) {
            return getCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 3);
        }
        if (position < 4) {
            throw new InvalidUtf8Exception("UTF-8 is not well formed");
        }
        if (!isContinuationByte(utf8[utf8Offset + position - 4])) {
            return getCodePointAtRaw(utf8, utf8Offset, utf8Length, position - 4);
        }

        // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
        throw new InvalidUtf8Exception("UTF-8 is not well formed");
    }

    /**
     * Decodes a UTF-8 slice into Unicode code points.
     *
     * @throws InvalidUtf8Exception if the input contains invalid UTF-8
     */
    public static int[] toCodePoints(Slice utf8)
    {
        return toCodePoints(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Decodes a UTF-8 byte array range into Unicode code points.
     *
     * @throws InvalidUtf8Exception if the input contains invalid UTF-8
     */
    public static int[] toCodePoints(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return toCodePointsRaw(utf8, offset, length);
    }

    private static int[] toCodePointsRaw(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (utf8Length == 0) {
            return new int[0];
        }

        if (isAsciiRaw(utf8, utf8Offset, utf8Length)) {
            int[] codePoints = new int[utf8Length];
            for (int index = 0; index < utf8Length; index++) {
                codePoints[index] = utf8[utf8Offset + index];
            }
            return codePoints;
        }

        int[] codePoints = new int[Math.max(8, utf8Length >>> 1)];
        int codePointCount = 0;
        int position = 0;
        while (position < utf8Length) {
            int codePoint = tryGetCodePointAtRaw(utf8, utf8Offset, utf8Length, position);
            if (codePoint < 0) {
                throw new InvalidUtf8Exception("Invalid UTF-8 sequence at position " + position);
            }

            if (codePointCount == codePoints.length) {
                codePoints = Arrays.copyOf(codePoints, codePoints.length * 2);
            }
            codePoints[codePointCount] = codePoint;
            codePointCount++;

            if (codePoint < 0x80) {
                position++;
            }
            else if (codePoint < 0x800) {
                position += 2;
            }
            else if (codePoint < 0x1_0000) {
                position += 3;
            }
            else {
                position += 4;
            }
        }

        if (codePointCount == codePoints.length) {
            return codePoints;
        }
        return Arrays.copyOf(codePoints, codePointCount);
    }

    /**
     * Decodes UTF-8 and returns UTF-8 byte lengths ({@code 1..4}) for each code point.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static byte[] codePointByteLengths(Slice utf8)
    {
        return codePointByteLengths(utf8.byteArray(), utf8.byteArrayOffset(), utf8.length());
    }

    /**
     * Decodes UTF-8 byte array range and returns UTF-8 byte lengths ({@code 1..4}) for each code point.
     * <p>
     * Note: This method does not explicitly check for valid UTF-8, and may
     * return incorrect results or throw an exception for invalid UTF-8.
     */
    public static byte[] codePointByteLengths(byte[] utf8, int offset, int length)
    {
        checkFromIndexSize(offset, length, utf8.length);
        return codePointByteLengthsRaw(utf8, offset, length);
    }

    private static byte[] codePointByteLengthsRaw(byte[] utf8, int utf8Offset, int utf8Length)
    {
        if (utf8Length == 0) {
            return new byte[0];
        }

        int first = utf8[utf8Offset] & 0xFF;
        if (first < 0x80 && isAsciiRaw(utf8, utf8Offset, utf8Length)) {
            if (utf8Length <= ASCII_LENGTHS.length) {
                return Arrays.copyOf(ASCII_LENGTHS, utf8Length);
            }
            return repeatedLengths(utf8Length, (byte) 1);
        }
        if (first >= 0xF0 && isFourByteRange(utf8, utf8Offset, utf8Length)) {
            return repeatedLengths(utf8Length / 4, (byte) 4);
        }

        byte[] lengths = new byte[Math.max(8, utf8Length >>> 1)];
        if (utf8Length < SWAR_BYTE_LENGTHS_THRESHOLD || hasFrequentThreeByteSequences((long) LONG_HANDLE.get(utf8, utf8Offset))) {
            return codePointByteLengthsScalar(utf8, utf8Offset, utf8Length, 0, lengths, 0);
        }
        return codePointByteLengthsSwar(utf8, utf8Offset, utf8Length, lengths);
    }

    // The scalar loop is faster on text dominated by three-byte sequences. Sample the
    // first word for two 1110xxxx leads, ignoring the last two bytes where a three-byte
    // sequence could not fit. This only selects the decoder and does not validate UTF-8.
    private static boolean hasFrequentThreeByteSequences(long word)
    {
        long leads = word & (word << 1) & (word << 2) & ~(word << 3) & 0x0000_8080_8080_8080L;
        return Long.bitCount(leads) >= 2;
    }

    // Check only the leading and continuation bits of complete sequences in a little-endian word.
    // Overlong encodings and surrogate sequences have the same lengths as in the scalar paths.
    private static boolean isTwoByteRun(long word)
    {
        return (word & 0xC0E0_C0E0_C0E0_C0E0L) == 0x80C0_80C0_80C0_80C0L;
    }

    private static boolean isFourByteRun(long word)
    {
        return (word & 0xC0C0_C0F8_C0C0_C0F8L) == 0x8080_80F0_8080_80F0L;
    }

    // Check the final pair first to reject a different-width suffix without scanning the
    // entire range twice. For an odd number of sequences, the last two pairs overlap.
    private static boolean isFourByteRange(byte[] utf8, int offset, int length)
    {
        if (length < Long.BYTES || (length & 3) != 0) {
            return false;
        }
        int last = offset + length - Long.BYTES;
        if (!isFourByteRun((long) LONG_HANDLE.get(utf8, last))) {
            return false;
        }
        for (int i = offset; i < last; i += Long.BYTES) {
            if (!isFourByteRun((long) LONG_HANDLE.get(utf8, i))) {
                return false;
            }
        }
        return true;
    }

    private static byte[] repeatedLengths(int count, byte width)
    {
        byte[] lengths = new byte[count];
        Arrays.fill(lengths, width);
        return lengths;
    }

    private static byte[] codePointByteLengthsSwar(byte[] utf8, int utf8Offset, int utf8Length, byte[] lengths)
    {
        int codePointCount = 0;
        int position = 0;
        // One-, two- and four-byte widths divide eight evenly, so each word ends at a code point boundary.
        while (position <= utf8Length - Long.BYTES && codePointCount <= lengths.length - Long.BYTES) {
            long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
            if ((word & TOP_MASK64) == 0) {
                LONG_HANDLE.set(lengths, codePointCount, 0x0101_0101_0101_0101L);
                codePointCount += Long.BYTES;
            }
            else if (isTwoByteRun(word)) {
                INT_HANDLE.set(lengths, codePointCount, 0x0202_0202);
                codePointCount += Integer.BYTES;
            }
            else if (isFourByteRun(word)) {
                SHORT_HANDLE.set(lengths, codePointCount, (short) 0x0404);
                codePointCount += Short.BYTES;
            }
            else {
                break;
            }
            position += Long.BYTES;
        }

        // Each new start byte completes the previous sequence. Seed the first one here.
        // pending counts bytes already seen in the unfinished sequence, and expected marks
        // the continuation bytes it still needs at the start of the next word.
        int firstLength = position < utf8Length ? lengthOfCodePointFromStartByteSafe(utf8[utf8Offset + position]) : 0;
        if (firstLength > 0 && firstLength <= 4) {
            position++;
            int pending = 1;
            long expected = TOP_MASK64 & ((1L << ((firstLength - 1) * Byte.SIZE)) - 1);
            while (position <= utf8Length - Long.BYTES) {
                long word = (long) LONG_HANDLE.get(utf8, utf8Offset + position);
                long nonAscii = word & TOP_MASK64;
                if ((nonAscii | expected) == 0 && codePointCount <= lengths.length - Long.BYTES) {
                    LONG_HANDLE.set(lengths, codePointCount, 0x0101_0101_0101_0100L + pending);
                    codePointCount += Long.BYTES;
                    pending = 1;
                    position += Long.BYTES;
                    continue;
                }

                // Check the positions of continuation bytes, including those owed by the previous
                // word. Leave unexpected byte layouts and leads longer than four bytes to the scalar loop.
                long lead = nonAscii & (word << 1);
                long continuation = nonAscii ^ lead;
                long lead3 = lead & (word << 2);
                long lead4 = lead3 & (word << 3);
                expected |= (lead << 8) | (lead3 << 16) | (lead4 << 24);
                if (continuation != expected || (lead4 & (word << 4)) != 0) {
                    break;
                }
                expected = (lead >>> 56) | (lead3 >>> 48) | (lead4 >>> 40);

                // Gather the high bit of each byte into a mask. The first length in the
                // table only includes bytes from this word, so add the carried bytes.
                int mask = (int) ((continuation * 0x0002_0408_1020_4081L) >>> 56);
                long packed = LENGTHS_BY_CONTINUATION_MASK[mask] + pending;
                if (codePointCount > lengths.length - Long.BYTES) {
                    // The remaining lengths may still fit, especially for two-byte text.
                    // Finish a short tail one length at a time to avoid growing and trimming.
                    if (utf8Length - position < 2 * Long.BYTES) {
                        break;
                    }
                    lengths = Arrays.copyOf(lengths, utf8Length);
                }
                LONG_HANDLE.set(lengths, codePointCount, packed);
                // Each start completes one sequence. Carry the last start and its trailing
                // continuations into the next word.
                codePointCount += Long.BYTES - Integer.bitCount(mask);
                pending = 1 + (Long.numberOfLeadingZeros(~continuation & TOP_MASK64) >>> 3);
                position += Long.BYTES;
            }
            // Resume at the last unreported start byte, including on malformed input.
            position -= pending;
        }
        return codePointByteLengthsScalar(utf8, utf8Offset, utf8Length, position, lengths, codePointCount);
    }

    private static byte[] codePointByteLengthsScalar(byte[] utf8, int utf8Offset, int utf8Length, int position, byte[] lengths, int codePointCount)
    {
        while (position < utf8Length) {
            // Check the wider sequences first, especially for the three-byte text routed here.
            byte startByte = utf8[utf8Offset + position];
            int codePointLength;
            if ((startByte & 0xF0) == 0xE0) {
                codePointLength = 3;
            }
            else if ((startByte & 0xF8) == 0xF0) {
                codePointLength = 4;
            }
            else {
                codePointLength = lengthOfCodePointFromStartByteSafe(startByte);
            }
            if (codePointLength < 0 || codePointLength > utf8Length - position) {
                throw new InvalidUtf8Exception("Invalid UTF-8 sequence at position " + position);
            }

            if (codePointCount == lengths.length) {
                lengths = Arrays.copyOf(lengths, utf8Length);
            }
            lengths[codePointCount] = (byte) codePointLength;
            codePointCount++;
            position += codePointLength;
        }

        if (codePointCount == lengths.length) {
            return lengths;
        }
        return Arrays.copyOf(lengths, codePointCount);
    }

    // Each clear bit marks a start byte. Pack the distances between starts into a
    // little-endian word, leaving the last sequence open until the next start arrives.
    // The first entry counts only bytes in this word. The caller adds the pending bytes
    // from the sequence that started in the previous word.
    private static long[] createLengthsByContinuationMask()
    {
        long[] lengths = new long[256];
        for (int mask = 0; mask < lengths.length; mask++) {
            int start = 0;
            int shift = 0;
            for (int i = 0; i < Long.BYTES; i++) {
                if ((mask & (1 << i)) == 0) {
                    lengths[mask] |= (long) (i - start) << shift;
                    shift += Byte.SIZE;
                    start = i;
                }
            }
        }
        return lengths;
    }

    /**
     * Encodes Unicode code points into UTF-8.
     *
     * @throws InvalidCodePointException if any code point is invalid
     */
    public static Slice fromCodePoints(int[] codePoints)
    {
        return fromCodePoints(codePoints, 0, codePoints.length);
    }

    /**
     * Encodes a range of Unicode code points into UTF-8.
     *
     * @throws InvalidCodePointException if any code point is invalid
     */
    public static Slice fromCodePoints(int[] codePoints, int offset, int length)
    {
        checkFromIndexSize(offset, length, codePoints.length);
        if (length == 0) {
            return Slices.EMPTY_SLICE;
        }
        return fromCodePointsRaw(codePoints, offset, length);
    }

    private static Slice fromCodePointsRaw(int[] codePoints, int codePointsOffset, int codePointsLength)
    {
        // Most input is ASCII: write it in one pass, and fall back to sizing the output first at the
        // first code point that is not ASCII. Input starting with a non-ASCII code point skips the pass.
        if (codePoints[codePointsOffset] >>> 7 == 0) {
            byte[] ascii = new byte[codePointsLength];
            int asciiLength = 0;
            while (asciiLength < codePointsLength) {
                int codePoint = codePoints[codePointsOffset + asciiLength];
                if (codePoint >>> 7 != 0) {
                    break;
                }
                ascii[asciiLength] = (byte) codePoint;
                asciiLength++;
            }
            if (asciiLength == codePointsLength) {
                return Slices.wrappedBuffer(ascii);
            }
        }

        int utf8Length = 0;
        for (int index = 0; index < codePointsLength; index++) {
            int codePoint = codePoints[codePointsOffset + index];
            int codePointLength = lengthOfCodePoint(codePoint);
            if (codePointLength == 3 && MIN_SURROGATE <= codePoint && codePoint <= MAX_SURROGATE) {
                throw new InvalidCodePointException(codePoint);
            }
            utf8Length += codePointLength;
        }

        byte[] utf8 = new byte[utf8Length];

        int position = 0;
        for (int index = 0; index < codePointsLength; index++) {
            int codePoint = codePoints[codePointsOffset + index];
            if (codePoint < 0x80) {
                utf8[position] = (byte) codePoint;
                position++;
            }
            else if (codePoint < 0x800) {
                utf8[position] = (byte) (0b1100_0000 | (codePoint >>> 6));
                utf8[position + 1] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
                position += 2;
            }
            else if (codePoint < 0x1_0000) {
                utf8[position] = (byte) (0b1110_0000 | ((codePoint >>> 12) & 0b0000_1111));
                utf8[position + 1] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
                utf8[position + 2] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
                position += 3;
            }
            else {
                utf8[position] = (byte) (0b1111_0000 | ((codePoint >>> 18) & 0b0000_0111));
                utf8[position + 1] = (byte) (0b1000_0000 | ((codePoint >>> 12) & 0b0011_1111));
                utf8[position + 2] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
                utf8[position + 3] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
                position += 4;
            }
        }

        return Slices.wrappedBuffer(utf8);
    }

    private static boolean isContinuationByte(byte b)
    {
        return (b & 0b1100_0000) == 0b1000_0000;
    }

    /**
     * Convert the code point to UTF-8.
     * <p>
     *
     * @throws InvalidCodePointException if code point is not within a valid range
     */
    public static Slice codePointToUtf8(int codePoint)
    {
        Slice utf8 = Slices.allocate(lengthOfCodePoint(codePoint));
        setCodePointAt(codePoint, utf8, 0);
        return utf8;
    }

    /**
     * Sets the UTF-8 sequence for code point at the {@code position}.
     *
     * @throws InvalidCodePointException if code point is not within a valid range
     */
    public static int setCodePointAt(int codePoint, Slice utf8, int position)
    {
        return setCodePointAt(codePoint, utf8.byteArray(), utf8.byteArrayOffset(), utf8.length(), position);
    }

    /**
     * Sets the UTF-8 sequence for code point at {@code position} within a UTF-8 byte array range.
     *
     * @throws InvalidCodePointException if code point is not within a valid range
     */
    public static int setCodePointAt(int codePoint, byte[] utf8, int offset, int length, int position)
    {
        checkFromIndexSize(offset, length, utf8.length);
        checkIndex(position, length);
        int codePointLength = lengthOfCodePoint(codePoint);
        if (codePointLength == 3 && MIN_SURROGATE <= codePoint && codePoint <= MAX_SURROGATE) {
            throw new InvalidCodePointException(codePoint);
        }
        checkFromIndexSize(position, codePointLength, length);
        int start = offset + position;

        switch (codePointLength) {
            case 1 -> {
                // 0xxx_xxxx
                utf8[start] = (byte) codePoint;
            }
            case 2 -> {
                // 110x_xxxx 10xx_xxxx
                utf8[start] = (byte) (0b1100_0000 | (codePoint >>> 6));
                utf8[start + 1] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            }
            case 3 -> {
                // 1110_xxxx 10xx_xxxx 10xx_xxxx
                utf8[start] = (byte) (0b1110_0000 | ((codePoint >>> 12) & 0b0000_1111));
                utf8[start + 1] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
                utf8[start + 2] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            }
            case 4 -> {
                // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
                utf8[start] = (byte) (0b1111_0000 | ((codePoint >>> 18) & 0b0000_0111));
                utf8[start + 1] = (byte) (0b1000_0000 | ((codePoint >>> 12) & 0b0011_1111));
                utf8[start + 2] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
                utf8[start + 3] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            }
            default -> throw new InvalidCodePointException(codePoint);
        }
        return codePointLength;
    }

    private static int setCodePointAtUnchecked(int codePoint, byte[] utf8, int position)
    {
        if (codePoint < 0) {
            throw new InvalidCodePointException(codePoint);
        }
        if (codePoint < 0x80) {
            // normal ASCII
            // 0xxx_xxxx
            utf8[position] = (byte) codePoint;
            return 1;
        }
        if (codePoint < 0x800) {
            // 110x_xxxx 10xx_xxxx
            utf8[position] = (byte) (0b1100_0000 | (codePoint >>> 6));
            utf8[position + 1] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            return 2;
        }
        if (MIN_SURROGATE <= codePoint && codePoint <= MAX_SURROGATE) {
            throw new InvalidCodePointException(codePoint);
        }
        if (codePoint < 0x1_0000) {
            // 1110_xxxx 10xx_xxxx 10xx_xxxx
            utf8[position] = (byte) (0b1110_0000 | ((codePoint >>> 12) & 0b0000_1111));
            utf8[position + 1] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
            utf8[position + 2] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            return 3;
        }
        if (codePoint < 0x11_0000) {
            // 1111_0xxx 10xx_xxxx 10xx_xxxx 10xx_xxxx
            utf8[position] = (byte) (0b1111_0000 | ((codePoint >>> 18) & 0b0000_0111));
            utf8[position + 1] = (byte) (0b1000_0000 | ((codePoint >>> 12) & 0b0011_1111));
            utf8[position + 2] = (byte) (0b1000_0000 | ((codePoint >>> 6) & 0b0011_1111));
            utf8[position + 3] = (byte) (0b1000_0000 | (codePoint & 0b0011_1111));
            return 4;
        }
        // Per RFC3629, UTF-8 is limited to 4 bytes, so more bytes are illegal
        throw new InvalidCodePointException(codePoint);
    }

    private static int countContinuationBytes(byte i8)
    {
        // see below
        int value = i8 & 0xff;
        return (value >>> 7) & (~value >>> 6);
    }

    private static int countContinuationBytes(int i32)
    {
        // see below
        i32 = ((i32 & TOP_MASK32) >>> 1) & (~i32);
        return Integer.bitCount(i32);
    }

    private static int countContinuationBytes(long i64)
    {
        // Count the number of bytes that match 0b10xx_xxxx as follows:
        // 1. Mask off the 8th bit of every byte and shift it into the 7th position.
        // 2. Then invert the bytes, which turns the 0 in the 7th bit to a one.
        // 3. And together the results of step 1 and 2, giving us a one in the 7th
        //    position if the byte matched.
        // 4. Count the number of bits in the result, which is the number of bytes
        //    that matched.
        i64 = ((i64 & TOP_MASK64) >>> 1) & (~i64);
        return Long.bitCount(i64);
    }

    // Each holder below populates one lookup table on demand. The build loops are placed in
    // static methods rather than a static initializer block so HotSpot applies on-stack
    // replacement during the ~1.1M-iteration loop — a <clinit> body does not get the same
    // aggressive compilation, and the difference is ~5x at cold start. Mapping surrogate code
    // points to REPLACEMENT_CODE_POINT matches Character.getType(cp) == SURROGATE in the old
    // static block: Character.to{Lower,Upper,Title}Case returns the surrogate unchanged there,
    // so the fill is required for parity. Character.isWhitespace returns false for surrogates
    // already, so the white-space table needs no surrogate fill.

    static final class LowerCodePoints
    {
        static final int[] TABLE = buildLowerCodePoints();

        private LowerCodePoints() {}

        private static int[] buildLowerCodePoints()
        {
            int[] table = new int[MAX_CODE_POINT + 1];
            for (int codePoint = 0; codePoint < MIN_SURROGATE; codePoint++) {
                table[codePoint] = Character.toLowerCase(codePoint);
            }
            Arrays.fill(table, MIN_SURROGATE, MAX_SURROGATE + 1, REPLACEMENT_CODE_POINT);
            for (int codePoint = MAX_SURROGATE + 1; codePoint <= MAX_CODE_POINT; codePoint++) {
                table[codePoint] = Character.toLowerCase(codePoint);
            }
            return table;
        }
    }

    static final class UpperCodePoints
    {
        static final int[] TABLE = buildUpperCodePoints();

        private UpperCodePoints() {}

        private static int[] buildUpperCodePoints()
        {
            int[] table = new int[MAX_CODE_POINT + 1];
            for (int codePoint = 0; codePoint < MIN_SURROGATE; codePoint++) {
                table[codePoint] = Character.toUpperCase(codePoint);
            }
            Arrays.fill(table, MIN_SURROGATE, MAX_SURROGATE + 1, REPLACEMENT_CODE_POINT);
            for (int codePoint = MAX_SURROGATE + 1; codePoint <= MAX_CODE_POINT; codePoint++) {
                table[codePoint] = Character.toUpperCase(codePoint);
            }
            return table;
        }
    }

    static final class TitleCodePoints
    {
        static final int[] TABLE = buildTitleCodePoints();

        private TitleCodePoints() {}

        private static int[] buildTitleCodePoints()
        {
            int[] table = new int[MAX_CODE_POINT + 1];
            for (int codePoint = 0; codePoint < MIN_SURROGATE; codePoint++) {
                table[codePoint] = Character.toTitleCase(codePoint);
            }
            Arrays.fill(table, MIN_SURROGATE, MAX_SURROGATE + 1, REPLACEMENT_CODE_POINT);
            for (int codePoint = MAX_SURROGATE + 1; codePoint <= MAX_CODE_POINT; codePoint++) {
                table[codePoint] = Character.toTitleCase(codePoint);
            }
            return table;
        }
    }

    static final class WhitespaceCodePoints
    {
        static final boolean[] TABLE = buildWhitespaceCodePoints();

        private WhitespaceCodePoints() {}

        private static boolean[] buildWhitespaceCodePoints()
        {
            boolean[] table = new boolean[MAX_CODE_POINT + 1];
            for (int codePoint = 0; codePoint <= MAX_CODE_POINT; codePoint++) {
                table[codePoint] = Character.isWhitespace(codePoint);
            }
            return table;
        }
    }
}
