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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static io.airlift.slice.SizeOf.SIZE_OF_BYTE;
import static io.airlift.slice.SizeOf.SIZE_OF_DOUBLE;
import static io.airlift.slice.SizeOf.SIZE_OF_FLOAT;
import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.SIZE_OF_SHORT;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.floatToIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSlice
{
    @Test
    public void testFillAndClear()
    {
        for (byte size = 0; size < 100; size++) {
            Slice slice = allocate(size);
            for (int i = 0; i < slice.length(); i++) {
                assertThat(slice.getByte(i)).isEqualTo((byte) 0);
            }
            slice.fill((byte) 0xA5);
            for (int i = 0; i < slice.length(); i++) {
                assertThat(slice.getByte(i)).isEqualTo((byte) 0xA5);
            }
            slice.clear();
            for (int i = 0; i < slice.length(); i++) {
                assertThat(slice.getByte(i)).isEqualTo((byte) 0);
            }
        }
    }

    @Test
    public void testEqualsHashCodeCompare()
    {
        for (int size = 0; size < 100; size++) {
            // self equals
            Slice slice = allocate(size);
            assertSlicesEquals(slice, slice);

            // equals other all zero
            Slice other = allocate(size);
            assertSlicesEquals(slice, other);

            // equals self fill pattern
            slice = allocate(size); // create a new slice since slices cache the hash code value
            slice.fill((byte) 0xA5);
            assertSlicesEquals(slice, slice);

            // equals other fill pattern
            other = allocate(size); // create a new slice since slices cache the hash code value
            other.fill((byte) 0xA5);
            assertSlicesEquals(slice, other);

            // different types
            assertThat(slice).isNotEqualTo(new Object());
            assertThat(new Object()).isNotEqualTo(slice);

            // different sizes
            Slice oneBigger = allocate(size + 1);
            oneBigger.fill((byte) 0xA5);
            assertThat(slice).isNotEqualTo(oneBigger);
            assertThat(oneBigger).isNotEqualTo(slice);
            assertThat(slice.compareTo(oneBigger) < 0).isTrue();
            assertThat(oneBigger.compareTo(slice) > 0).isTrue();
            assertThat(slice.equals(0, size, oneBigger, 0, size + 1)).isFalse();
            assertThat(oneBigger.equals(0, size + 1, slice, 0, size)).isFalse();
            assertThat(slice.compareTo(0, size, oneBigger, 0, size + 1) < 0).isTrue();
            assertThat(oneBigger.compareTo(0, size + 1, slice, 0, size) > 0).isTrue();

            // different in one byte
            for (int i = 1; i < slice.length(); i++) {
                slice.setByte(i - 1, 0xA5);
                assertThat(slice.equals(i - 1, size - i, other, i - 1, size - i)).isTrue();
                slice.setByte(i, 0xFF);
                assertThat(slice).isNotEqualTo(other);
                assertThat(slice.equals(i, size - i, other, i, size - i)).isFalse();
                assertThat(slice.compareTo(0, size, oneBigger, 0, size + 1) > 0).isTrue();
            }

            // compare with empty slice
            if (slice.length() > 0) {
                testCompareWithEmpty(size, slice);
            }
        }
    }

    private static void testCompareWithEmpty(int size, Slice slice)
    {
        assertThat(slice).isNotEqualTo(EMPTY_SLICE);
        assertThat(EMPTY_SLICE).isNotEqualTo(slice);

        assertThat(slice.equals(0, size, EMPTY_SLICE, 0, 0)).isFalse();
        assertThat(EMPTY_SLICE.equals(0, 0, slice, 0, size)).isFalse();

        assertThat(slice.compareTo(0, size, EMPTY_SLICE, 0, 0) > 0).isTrue();
        assertThat(EMPTY_SLICE.compareTo(0, 0, slice, 0, size) < 0).isTrue();

        assertThatThrownBy(() -> slice.equals(0, size, EMPTY_SLICE, 0, size))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> EMPTY_SLICE.equals(0, size, slice, 0, size))
                .isInstanceOf(IndexOutOfBoundsException.class);

        assertThatThrownBy(() -> slice.compareTo(0, size, EMPTY_SLICE, 0, size))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> EMPTY_SLICE.compareTo(0, size, slice, 0, size))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testBackingByteArray()
    {
        byte[] bytes = new byte[Byte.MAX_VALUE];
        for (int i = 0; i < bytes.length; i++) {
            Slice slice = Slices.wrappedBuffer(bytes, i, bytes.length - i);
            assertThat(slice.byteArrayOffset()).isEqualTo(i);
            assertThat(slice.byteArray()).isSameAs(bytes);
            bytes[i] = (byte) i;
            assertThat(slice.getByte(0)).isEqualTo((byte) i);
        }
    }

    private static void assertSlicesEquals(Slice slice, Slice other)
    {
        int size = slice.length();

        assertThat(slice).isEqualTo(other);
        assertThat(slice.equals(0, size, other, 0, size)).isTrue();
        assertThat(slice.hashCode()).isEqualTo(other.hashCode());
        assertThat(slice.hashCode()).isEqualTo(other.hashCode(0, size));
        assertThat(slice.compareTo(other)).isEqualTo(0);
        assertThat(slice.compareTo(0, size, other, 0, size)).isEqualTo(0);
        for (int i = 0; i < slice.length(); i++) {
            assertThat(slice.equals(i, size - i, other, i, size - i)).isTrue();
            assertThat(slice.equals(i, size - i, other.byteArray(), other.byteArrayOffset() + i, size - i)).isTrue();
            assertThat(slice.hashCode(i, size - i)).isEqualTo(other.hashCode(i, size - i));
            assertThat(slice.compareTo(i, size - i, other, i, size - i)).isEqualTo(0);
        }
        for (int i = 0; i < slice.length(); i++) {
            assertThat(slice.equals(0, size - i, other, 0, size - i)).isTrue();
            assertThat(slice.hashCode(0, size - i)).isEqualTo(other.hashCode(0, size - i));
            assertThat(slice.compareTo(0, size - i, other, 0, size - i)).isEqualTo(0);
        }
    }

    @Test
    public void testToString()
    {
        assertThat(Slices.copiedBuffer("apple", UTF_8).toString(UTF_8)).isEqualTo("apple");

        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertToStrings(allocate(size), index);
            }
        }
    }

    @Test
    public void testUtf8Conversion()
    {
        String s = "apple \u2603 snowman";
        Slice slice = Slices.copiedBuffer(s, UTF_8);

        assertThat(utf8Slice(s)).isEqualTo(slice);
        assertThat(slice.toStringUtf8()).isEqualTo(s);
        assertThat(utf8Slice(s).toStringUtf8()).isEqualTo(s);
    }

    @SuppressWarnings("CharUsedInArithmeticContext")
    private static void assertToStrings(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        char[] chars = new char[(slice.length() - index) / 2];
        for (int i = 0; i < chars.length; i++) {
            chars[i] = (char) ('a' + (i % 26));
        }
        String string = new String(chars);
        Slice value = Slices.copiedBuffer(string, UTF_8);
        slice.setBytes(index, value);
        assertThat(slice.toString(index, value.length(), UTF_8)).isEqualTo(string);

        for (int length = 0; length < value.length(); length++) {
            slice.fill((byte) 0xFF);
            slice.setBytes(index, value, 0, length);
            assertThat(slice.toString(index, length, UTF_8)).isEqualTo(string.substring(0, length));
        }
    }

    @Test
    public void testByte()
    {
        for (byte size = 0; size < 100; size++) {
            for (byte index = 0; index < (size - SIZE_OF_BYTE); index++) {
                assertByte(allocate(size), index);
            }
        }
    }

    private static void assertByte(Slice slice, byte index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get unsigned value
        slice.setByte(index, 0xA5);
        assertThat(slice.getUnsignedByte(index)).isEqualTo((short) 0x0000_00A5);

        // set and get the value
        slice.setByte(index, 0xA5);
        assertThat(slice.getByte(index)).isEqualTo((byte) 0xA5);

        assertThatThrownBy(() -> slice.getByte(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);

        assertThatThrownBy(() -> slice.getByte((slice.length() - SIZE_OF_BYTE) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);

        assertThatThrownBy(() -> slice.getByte(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);

        assertThatThrownBy(() -> slice.getByte(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testShort()
    {
        for (short size = 0; size < 100; size++) {
            for (short index = 0; index < (size - SIZE_OF_SHORT); index++) {
                assertShort(allocate(size), index);
            }
        }
    }

    private static void assertShort(Slice slice, short index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        slice.setShort(index, 0xAA55);
        assertThat(slice.getShort(index)).isEqualTo((short) 0xAA55);

        assertThatThrownBy(() -> slice.getShort(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getShort((slice.length() - SIZE_OF_SHORT) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getShort(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getShort(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testInt()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < (size - SIZE_OF_INT); index++) {
                assertInt(allocate(size), index);
            }
        }
    }

    private static void assertInt(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        slice.setInt(index, 0xAAAA_5555);
        assertThat(slice.getInt(index)).isEqualTo(0xAAAA_5555);

        assertThatThrownBy(() -> slice.getInt(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getInt((slice.length() - SIZE_OF_INT) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getInt(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getInt(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testLong()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < (size - SIZE_OF_LONG); index++) {
                assertLong(allocate(size), index);
            }
        }
    }

    private static void assertLong(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        slice.setLong(index, 0xAAAA_AAAA_5555_5555L);
        assertThat(slice.getLong(index)).isEqualTo(0xAAAA_AAAA_5555_5555L);

        assertThatThrownBy(() -> slice.getLong(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getLong((slice.length() - SIZE_OF_LONG) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getLong(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getLong(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testFloat()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < (size - SIZE_OF_FLOAT); index++) {
                assertFloat(allocate(size), index);
            }
        }
    }

    private static void assertFloat(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        slice.setFloat(index, intBitsToFloat(0xAAAA_5555));
        assertThat(floatToIntBits(slice.getFloat(index))).isEqualTo(0xAAAA_5555);

        assertThatThrownBy(() -> slice.getFloat(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getFloat((slice.length() - SIZE_OF_FLOAT) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getFloat(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getFloat(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testDouble()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < (size - SIZE_OF_DOUBLE); index++) {
                assertDouble(allocate(size), index);
            }
        }
    }

    private static void assertDouble(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // set and get the value
        slice.setDouble(index, longBitsToDouble(0xAAAA_AAAA_5555_5555L));
        assertThat(doubleToLongBits(slice.getDouble(index))).isEqualTo(0xAAAA_AAAA_5555_5555L);

        assertThatThrownBy(() -> slice.getDouble(-1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getDouble((slice.length() - SIZE_OF_DOUBLE) + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getDouble(slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getDouble(slice.length() + 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testBytesArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertBytesArray(allocate(size), index);
            }
        }
    }

    private static void assertBytesArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        byte[] value = new byte[slice.length()];
        Arrays.fill(value, (byte) 0xFF);
        assertThat(slice.getBytes()).isEqualTo(value);

        // set and get the value
        value = new byte[(slice.length() - index) / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) i;
        }
        slice.setBytes(index, value);
        assertThat(slice.getBytes(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setBytes(index, value, 0, length);
            assertThat(slice.getBytes(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setBytes(slice.length() - 1, new byte[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setBytes(slice.length() - 1, new byte[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testShortsArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertShortsArray(allocate(size), index);
            }
        }
    }

    private static void assertShortsArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        short[] value = new short[(slice.length() - index) / 2];
        slice.getShorts(index, value);
        for (short v : value) {
            assertThat(v).isEqualTo((short) -1);
        }
        Arrays.fill(value, (short) -1);
        assertThat(slice.getShorts(index, value.length)).isEqualTo(value);

        // set and get the value
        value = new short[value.length / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = (short) i;
        }
        slice.setShorts(index, value);
        assertThat(slice.getShorts(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setShorts(index, value, 0, length);
            assertThat(slice.getShorts(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setShorts(slice.length() - 1, new short[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setShorts(slice.length() - 1, new short[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testIntsArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertIntsArray(allocate(size), index);
            }
        }
    }

    private static void assertIntsArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        int[] value = new int[(slice.length() - index) / 4];
        slice.getInts(index, value);
        for (int v : value) {
            assertThat(v).isEqualTo(-1);
        }
        Arrays.fill(value, -1);
        assertThat(slice.getInts(index, value.length)).isEqualTo(value);

        // set and get the value
        value = new int[value.length / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = i;
        }
        slice.setInts(index, value);
        assertThat(slice.getInts(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setInts(index, value, 0, length);
            assertThat(slice.getInts(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setInts(slice.length() - 1, new int[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setInts(slice.length() - 1, new int[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testLongsArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertLongsArray(allocate(size), index);
            }
        }
    }

    private static void assertLongsArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        long[] value = new long[(slice.length() - index) / 8];
        slice.getLongs(index, value);
        for (long v : value) {
            assertThat(v).isEqualTo(-1);
        }
        Arrays.fill(value, -1L);
        assertThat(slice.getLongs(index, value.length)).isEqualTo(value);

        // set and get the value
        value = new long[value.length / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = i;
        }
        slice.setLongs(index, value);
        assertThat(slice.getLongs(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setLongs(index, value, 0, length);
            assertThat(slice.getLongs(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setLongs(slice.length() - 1, new long[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setLongs(slice.length() - 1, new long[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testFloatsArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertFloatsArray(allocate(size), index);
            }
        }
    }

    private static void assertFloatsArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        float[] value = new float[(slice.length() - index) / 4];
        slice.getFloats(index, value);
        for (float v : value) {
            assertThat(v).isNaN();
        }
        Arrays.fill(value, intBitsToFloat(-1));
        assertThat(slice.getFloats(index, value.length)).isEqualTo(value);

        // set and get the value
        value = new float[value.length / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = i;
        }
        slice.setFloats(index, value);
        assertThat(slice.getFloats(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setFloats(index, value, 0, length);
            assertThat(slice.getFloats(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setFloats(slice.length() - 1, new float[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setFloats(slice.length() - 1, new float[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testDoublesArray()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertDoublesArray(allocate(size), index);
            }
        }
    }

    private static void assertDoublesArray(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        double[] value = new double[(slice.length() - index) / 8];
        slice.getDoubles(index, value);
        for (double v : value) {
            assertThat(v).isNaN();
        }
        Arrays.fill(value, longBitsToDouble(-1));
        assertThat(slice.getDoubles(index, value.length)).isEqualTo(value);

        // set and get the value
        value = new double[value.length / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = i;
        }
        slice.setDoubles(index, value);
        assertThat(slice.getDoubles(index, value.length)).isEqualTo(value);

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setDoubles(index, value, 0, length);
            assertThat(slice.getDoubles(index, length)).isEqualTo(Arrays.copyOf(value, length));
        }

        assertThatThrownBy(() -> slice.setDoubles(slice.length() - 1, new double[10]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.setDoubles(slice.length() - 1, new double[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testBytesSlice()
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertBytesSlice(allocate(size), index);
            }
        }
    }

    @Test
    public void testClear()
    {
        byte[] bytes = new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8};

        Slice slice = Slices.wrappedBuffer(bytes);

        assertThat(slice.getByte(1)).isEqualTo((byte) 1);
        assertThat(slice.getByte(2)).isEqualTo((byte) 2);
        slice.clear(1, 1);
        assertThat(slice.getByte(1)).isEqualTo((byte) 0);
        assertThat(slice.getByte(2)).isEqualTo((byte) 2);
    }

    private void assertBytesSlice(Slice slice, int index)
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        // compare to self slice
        assertThat(slice.slice(0, slice.length())).isEqualTo(slice);
        Slice value = allocate(slice.length());
        slice.getBytes(0, value, 0, slice.length());
        assertThat(value).isEqualTo(slice);

        // set and get the value
        value = allocate((slice.length() - index) / 2);
        for (int i = 0; i < value.length(); i++) {
            value.setByte(i, i);
        }

        // check by slicing out the region
        slice.setBytes(index, value);
        assertThat(value).isEqualTo(slice.slice(index, value.length()));

        // check by getting out the region
        Slice tempValue = allocate(value.length());
        slice.getBytes(index, tempValue, 0, tempValue.length());
        assertThat(tempValue).isEqualTo(slice.slice(index, tempValue.length()));
        assertThat(tempValue.equals(0, tempValue.length(), slice, index, tempValue.length())).isTrue();

        for (int length = 0; length < value.length(); length++) {
            slice.fill((byte) 0xFF);
            slice.setBytes(index, value, 0, length);

            // check by slicing out the region
            assertThat(value.slice(0, length)).isEqualTo(slice.slice(index, length));
            assertThat(value.equals(0, length, slice, index, length)).isTrue();

            // check by getting out the region
            tempValue = allocate(length);
            slice.getBytes(index, tempValue);
            assertThat(tempValue).isEqualTo(slice.slice(index, length));
            assertThat(tempValue.equals(0, length, slice, index, length)).isTrue();
        }

        assertThatThrownBy(() -> slice.getBytes(slice.length() - 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getBytes(slice.length() - 1, new byte[20]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.getBytes(slice.length() - 1, new byte[20], 1, 10))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testBytesStreams()
            throws Exception
    {
        for (int size = 0; size < 100; size++) {
            for (int index = 0; index < size; index++) {
                assertBytesStreams(allocate(size), index);
            }
        }
        assertBytesStreams(allocate(16 * 1024), 3);
    }

    private static void assertBytesStreams(Slice slice, int index)
            throws Exception
    {
        // fill slice with FF
        slice.fill((byte) 0xFF);

        byte[] value = new byte[slice.length()];
        Arrays.fill(value, (byte) 0xFF);
        assertThat(slice.getBytes()).isEqualTo(value);

        // set and get the value
        value = new byte[(slice.length() - index) / 2];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) i;
        }
        slice.setBytes(index, new ByteArrayInputStream(value), value.length);
        assertThat(slice.getBytes(index, value.length)).isEqualTo(value);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        slice.getBytes(index, out, value.length);
        assertThat(slice.getBytes(index, value.length)).isEqualTo(out.toByteArray());

        for (int length = 0; length < value.length; length++) {
            slice.fill((byte) 0xFF);
            slice.setBytes(index, new ByteArrayInputStream(value), length);
            assertThat(slice.getBytes(index, length)).isEqualTo(Arrays.copyOf(value, length));

            out = new ByteArrayOutputStream();
            slice.getBytes(index, out, length);
            assertThat(slice.getBytes(index, length)).isEqualTo(out.toByteArray());
        }
    }

    @Test
    public void testRetainedSize()
            throws Exception
    {
        int sliceInstanceSize = instanceSize(Slice.class);
        Slice slice = Slices.allocate(10);
        assertThat(slice.getRetainedSize()).isEqualTo(sizeOfByteArray(10) + sliceInstanceSize);
        assertThat(slice.length()).isEqualTo(10);
        Slice subSlice = slice.slice(0, 1);
        assertThat(subSlice.getRetainedSize()).isEqualTo(sizeOfByteArray(10) + sliceInstanceSize);
        assertThat(subSlice.length()).isEqualTo(1);
    }

    @Test
    public void testCopyOf()
            throws Exception
    {
        // slightly stronger guarantees for empty slice
        assertThat(EMPTY_SLICE.copy()).isSameAs(EMPTY_SLICE);
        assertThat(utf8Slice("hello world").copy(1, 0)).isSameAs(EMPTY_SLICE);

        Slice slice = utf8Slice("hello world");
        assertThat(slice.copy()).isEqualTo(slice);
        assertThat(slice.copy(1, 3)).isEqualTo(slice.slice(1, 3));

        // verify it's an actual copy
        Slice original = utf8Slice("hello world");
        Slice copy = original.copy();

        original.fill((byte) 0);
        assertThat(copy).isEqualTo(utf8Slice("hello world"));

        // read before beginning
        assertThatThrownBy(() -> slice.copy(-1, slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);

        // read after end
        assertThatThrownBy(() -> slice.copy(slice.length() + 1, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);

        // start before but extend past end
        assertThatThrownBy(() -> slice.copy(1, slice.length()))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testIndexOf()
    {
        assertIndexOf(utf8Slice("no-match-bigger"), utf8Slice("test"));
        assertIndexOf(utf8Slice("no"), utf8Slice("test"));

        assertIndexOf(utf8Slice("test"), utf8Slice("test"));
        assertIndexOf(utf8Slice("test-start"), utf8Slice("test"));
        assertIndexOf(utf8Slice("end-test"), utf8Slice("test"));
        assertIndexOf(utf8Slice("a-test-middle"), utf8Slice("test"));
        assertIndexOf(utf8Slice("this-test-is-a-test"), utf8Slice("test"));

        assertIndexOf(utf8Slice("test"), EMPTY_SLICE, 0, 0);
        assertIndexOf(EMPTY_SLICE, utf8Slice("test"), 0, -1);

        assertIndexOf(utf8Slice("test"), utf8Slice("no"), 4, -1);
        assertIndexOf(utf8Slice("test"), utf8Slice("no"), 5, -1);
        assertIndexOf(utf8Slice("test"), utf8Slice("no"), -1, -1);
    }

    @Test
    public void testIndexOfInRegion()
    {
        // Use a non-zero baseOffset slice and non-zero baseOffset patterns throughout
        byte[] backing = "PREFIX|this-test-is-a-test-and-also-ab-abc-test-end|SUFFIX".getBytes(UTF_8);
        int baseOffset = "PREFIX|".length();
        int viewLength = backing.length - baseOffset - "|SUFFIX".length();
        Slice slice = Slices.wrappedBuffer(backing, baseOffset, viewLength);

        Slice testPat = Slices.wrappedBuffer("##test##".getBytes(UTF_8), 2, 4);
        Slice oneBytePat = Slices.wrappedBuffer("##t##".getBytes(UTF_8), 2, 1);
        Slice twoBytePat = Slices.wrappedBuffer("##ab##".getBytes(UTF_8), 2, 2);
        Slice threeBytePat = Slices.wrappedBuffer("##abc##".getBytes(UTF_8), 2, 3);

        // Full range matches indexOf(target)
        assertThat(slice.indexOf(testPat, 0, slice.length())).isEqualTo(5);
        assertThat(slice.indexOf(oneBytePat, 0, slice.length())).isEqualTo(0);
        assertThat(slice.indexOf(twoBytePat, 0, slice.length())).isEqualTo(29);
        assertThat(slice.indexOf(threeBytePat, 0, slice.length())).isEqualTo(32);

        // Match at offset and ending at offset + length
        assertThat(slice.indexOf(testPat, 5, 4)).isEqualTo(5);
        assertThat(slice.indexOf(testPat, 5, 10)).isEqualTo(5);
        assertThat(slice.indexOf(testPat, 0, 9)).isEqualTo(5);
        assertThat(slice.indexOf(testPat, 6, 13)).isEqualTo(15);

        // Partial match crossing offset + length must return -1
        assertThat(slice.indexOf(testPat, 0, 8)).isEqualTo(-1);
        assertThat(slice.indexOf(testPat, 5, 3)).isEqualTo(-1);
        assertThat(slice.indexOf(testPat, 6, 12)).isEqualTo(-1);
        assertThat(slice.indexOf(twoBytePat, 25, 5)).isEqualTo(-1);
        assertThat(slice.indexOf(threeBytePat, 30, 4)).isEqualTo(-1);

        // Pattern exists before offset or after offset + length only
        assertThat(slice.indexOf(testPat, 9, 6)).isEqualTo(-1);
        assertThat(slice.indexOf(oneBytePat, 20, 10)).isEqualTo(-1);
        assertThat(slice.indexOf(twoBytePat, 0, 29)).isEqualTo(-1);

        // 4+ byte needle specifically exercising the SWAR 4-byte path (length >= 8 and candidates < 16)
        byte[] swarBacking = "ZZZZxxxxxxxxtestZZZZ".getBytes(UTF_8);
        Slice swarSlice = Slices.wrappedBuffer(swarBacking, 4, 16); // "xxxxxxxxtestZZZZ"
        assertThat(swarSlice.indexOf(testPat, 0, 12)).isEqualTo(8);   // match ending at offset + length (9 candidates)
        assertThat(swarSlice.indexOf(testPat, 0, 11)).isEqualTo(-1);  // partial match crossing offset + length (8 candidates)
        assertThat(swarSlice.indexOf(testPat, 1, 11)).isEqualTo(8);   // non-zero offset, match ending at offset + length
        assertThat(swarSlice.indexOf(testPat, 1, 10)).isEqualTo(-1);  // non-zero offset, partial match crossing end
        assertThat(swarSlice.indexOf(testPat, 4, 12)).isEqualTo(8);   // match in middle after SWAR 4-byte skip

        // Short (< 4 byte) needle in brute-force path vs vector path
        byte[] shortBacking = "!!0123456789abcdefghij0123456789abc!!".getBytes(UTF_8);
        Slice shortSlice = Slices.wrappedBuffer(shortBacking, 2, shortBacking.length - 4);
        assertThat(shortSlice.indexOf(twoBytePat, 5, 10)).isEqualTo(10);  // brute force (9 candidates)
        assertThat(shortSlice.indexOf(twoBytePat, 5, 6)).isEqualTo(-1);   // partial match crossing end
        assertThat(shortSlice.indexOf(threeBytePat, 0, 33)).isEqualTo(10); // vector path (31 candidates)
        assertThat(shortSlice.indexOf(threeBytePat, 11, 22)).isEqualTo(30); // vector path, match ending at offset + length
        assertThat(shortSlice.indexOf(threeBytePat, 11, 21)).isEqualTo(-1); // vector path, partial match crossing end

        // Long ranges triggering SliceVector.indexOf (including inline check, 16..19 candidates, and 64+ candidates)
        byte[] longBacking = new byte[300];
        Arrays.fill(longBacking, (byte) 'a');
        Slice longNeedle = Slices.wrappedBuffer("##aaab##".getBytes(UTF_8), 2, 4);
        int needlePos = 150;
        longBacking[needlePos + 3] = (byte) 'b'; // "aaab" at backing[150..154)
        Slice longSlice = Slices.wrappedBuffer(longBacking, 10, 260); // needle is at index 140..144 in longSlice
        // Inline match positions (offset .. offset + 3) when candidates >= 16
        assertThat(longSlice.indexOf(longNeedle, 140, 40)).isEqualTo(140);
        assertThat(longSlice.indexOf(longNeedle, 137, 40)).isEqualTo(140);
        // First vector position (offset + 4) when candidates >= 20
        assertThat(longSlice.indexOf(longNeedle, 136, 40)).isEqualTo(140);
        // 16..19 candidates (vectorStart == offset)
        assertThat(longSlice.indexOf(longNeedle, 125, 19)).isEqualTo(140); // 16 candidates, match at lastValidIndex
        assertThat(longSlice.indexOf(longNeedle, 125, 18)).isEqualTo(-1);  // partial match crossing end
        assertThat(longSlice.indexOf(longNeedle, 122, 22)).isEqualTo(140); // 19 candidates, match at lastValidIndex
        assertThat(longSlice.indexOf(longNeedle, 122, 21)).isEqualTo(-1);  // partial match crossing end
        // Long range with match far into vector loop and ending exactly at offset + length
        assertThat(longSlice.indexOf(longNeedle, 5, 139)).isEqualTo(140);
        assertThat(longSlice.indexOf(longNeedle, 5, 138)).isEqualTo(-1);
        // 1-byte needle in long range (SliceVector.indexOfByte)
        Slice singleB = Slices.wrappedBuffer("##b##".getBytes(UTF_8), 2, 1);
        assertThat(longSlice.indexOf(singleB, 5, 139)).isEqualTo(143);
        assertThat(longSlice.indexOf(singleB, 5, 138)).isEqualTo(-1);

        // Empty target and empty range semantics (consistent with indexOf(Slice, int) and slice(offset, length).indexOf(target))
        assertThat(slice.indexOf(EMPTY_SLICE, 0, slice.length())).isEqualTo(0);
        assertThat(slice.indexOf(EMPTY_SLICE, 7, 5)).isEqualTo(7);
        assertThat(slice.indexOf(EMPTY_SLICE, 0, 0)).isEqualTo(-1);
        assertThat(slice.indexOf(EMPTY_SLICE, 7, 0)).isEqualTo(-1);
        assertThat(slice.indexOf(EMPTY_SLICE, slice.length(), 0)).isEqualTo(-1);
        assertThat(EMPTY_SLICE.indexOf(EMPTY_SLICE, 0, 0)).isEqualTo(-1);
        assertThat(EMPTY_SLICE.indexOf(testPat, 0, 0)).isEqualTo(-1);
        assertThat(slice.indexOf(testPat, 0, 0)).isEqualTo(-1);
        assertThat(slice.indexOf(testPat, slice.length(), 0)).isEqualTo(-1);

        // target.length() > length (even though target fits in the rest of slice)
        assertThat(slice.indexOf(testPat, 5, 2)).isEqualTo(-1);
        assertThat(slice.indexOf(testPat, 5, 3)).isEqualTo(-1);

        // Invalid offset/length throw IndexOutOfBoundsException
        assertThatThrownBy(() -> slice.indexOf(testPat, -1, 4)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOf(testPat, 0, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOf(testPat, 1, slice.length())).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOf(testPat, slice.length() + 1, 0)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOf(testPat, Integer.MAX_VALUE, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> EMPTY_SLICE.indexOf(EMPTY_SLICE, 0, 1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testIndexOfInRegionBoundaries()
    {
        Random random = new Random(123);
        byte[] alphabet = {(byte) 'a', (byte) 'b', (byte) 'c', (byte) 0x80, (byte) 0xFF};
        byte absent = (byte) 'Z';
        int[] baseOffsets = {0, 3, 15};
        int[] rangeLengths = {0, 1, 2, 3, 4, 7, 8, 9, 12, 15, 16, 17, 19, 20, 23, 31, 32, 33, 63, 64, 65, 130};
        int[] patternLengths = {0, 1, 2, 3, 4, 5, 8, 16};

        for (int baseOffset : baseOffsets) {
            byte[] backing = new byte[baseOffset + 200];
            Arrays.fill(backing, (byte) 0xFF);
            for (int i = 0; i < 180; i++) {
                backing[baseOffset + i] = alphabet[random.nextInt(alphabet.length)];
            }
            Slice view = Slices.wrappedBuffer(backing, baseOffset, 180);

            for (int rangeOffset : new int[] {0, 1, 5, 17}) {
                for (int rangeLength : rangeLengths) {
                    if (rangeOffset + rangeLength > view.length()) {
                        continue;
                    }
                    for (int patLen : patternLengths) {
                        byte[] patBacking = new byte[patLen + 6];
                        Arrays.fill(patBacking, absent);
                        int patOffset = 3;
                        for (int i = 0; i < patLen; i++) {
                            patBacking[patOffset + i] = alphabet[random.nextInt(alphabet.length)];
                        }
                        Slice pattern = Slices.wrappedBuffer(patBacking, patOffset, patLen);

                        int subResult = view.slice(rangeOffset, rangeLength).indexOf(pattern);
                        int expected = subResult < 0 ? -1 : rangeOffset + subResult;
                        assertThat(view.indexOf(pattern, rangeOffset, rangeLength))
                                .describedAs("indexOf range baseOffset=%d rangeOffset=%d rangeLength=%d patLen=%d", baseOffset, rangeOffset, rangeLength, patLen)
                                .isEqualTo(expected);
                        assertThat(view.indexOfBruteForce(pattern, rangeOffset, rangeOffset + rangeLength))
                                .describedAs("indexOfBruteForce range baseOffset=%d rangeOffset=%d rangeLength=%d patLen=%d", baseOffset, rangeOffset, rangeLength, patLen)
                                .isEqualTo(expected);

                        // Plant a match straddling rangeOffset + rangeLength
                        if (rangeLength >= 1 && patLen >= 2 && rangeOffset + rangeLength - 1 + patLen <= view.length()) {
                            byte[] straddleBacking = backing.clone();
                            System.arraycopy(patBacking, patOffset, straddleBacking, baseOffset + rangeOffset + rangeLength - 1, patLen);
                            Slice straddleView = Slices.wrappedBuffer(straddleBacking, baseOffset, 180);
                            int straddleSub = straddleView.slice(rangeOffset, rangeLength).indexOf(pattern);
                            int straddleExpected = straddleSub < 0 ? -1 : rangeOffset + straddleSub;
                            assertThat(straddleView.indexOf(pattern, rangeOffset, rangeLength))
                                    .describedAs("indexOf straddle baseOffset=%d rangeOffset=%d rangeLength=%d patLen=%d", baseOffset, rangeOffset, rangeLength, patLen)
                                    .isEqualTo(straddleExpected);
                            assertThat(straddleView.indexOfBruteForce(pattern, rangeOffset, rangeOffset + rangeLength))
                                    .describedAs("indexOfBruteForce straddle baseOffset=%d rangeOffset=%d rangeLength=%d patLen=%d", baseOffset, rangeOffset, rangeLength, patLen)
                                    .isEqualTo(straddleExpected);
                        }
                    }
                }
            }
        }
    }

    public static void assertIndexOf(Slice data, Slice pattern, int offset, int expected)
    {
        assertThat(data.indexOf(pattern, offset)).isEqualTo(expected);
        assertThat(data.indexOfBruteForce(pattern, offset)).isEqualTo(expected);
    }

    private static void assertLastIndexOf(Slice data, Slice pattern, int expected)
    {
        assertLastIndexOf(data, pattern, data.length(), expected);
    }

    private static void assertLastIndexOf(Slice data, Slice pattern, int offset, int expected)
    {
        assertThat(data.lastIndexOf(pattern, offset))
                .describedAs("Slice '%s'.lastIndexOf('%s', %d)".formatted(data.toStringUtf8(), pattern.toStringUtf8(), offset))
                .isEqualTo(expected);
        assertThat(data.toStringUtf8().lastIndexOf(pattern.toStringUtf8(), offset))
                .describedAs("String '%s'.lastIndexOf('%s', %d)".formatted(data.toStringUtf8(), pattern.toStringUtf8(), offset))
                .isEqualTo(expected);
    }

    public static void assertIndexOf(Slice data, Slice pattern)
    {
        int index;

        List<Integer> bruteForce = new ArrayList<>();
        index = 0;
        while (index >= 0 && index < data.length()) {
            index = data.indexOfBruteForce(pattern, index);
            if (index >= 0) {
                bruteForce.add(index);
                index++;
            }
        }

        List<Integer> indexOf = new ArrayList<>();
        index = 0;
        while (index >= 0 && index < data.length()) {
            index = data.indexOf(pattern, index);
            if (index >= 0) {
                indexOf.add(index);
                index++;
            }
        }

        assertThat(bruteForce).isEqualTo(indexOf);
    }

    @Test
    public void testLastIndexOf()
    {
        // no match
        assertLastIndexOf(utf8Slice("no-match-bigger"), utf8Slice("test"), -1);
        assertLastIndexOf(utf8Slice("no"), utf8Slice("test"), -1);

        // exact match
        assertLastIndexOf(utf8Slice("test"), utf8Slice("test"), 0);

        // match at start
        assertLastIndexOf(utf8Slice("test-start"), utf8Slice("test"), 0);

        // match at end
        assertLastIndexOf(utf8Slice("end-test"), utf8Slice("test"), 4);

        // match in middle
        assertLastIndexOf(utf8Slice("a-test-middle"), utf8Slice("test"), 2);

        // multiple matches - should return last
        assertLastIndexOf(utf8Slice("this-test-is-a-test"), utf8Slice("test"), 15);

        // empty pattern
        assertLastIndexOf(utf8Slice("test"), EMPTY_SLICE, 4);

        // empty data
        assertLastIndexOf(EMPTY_SLICE, EMPTY_SLICE, 0);
        assertLastIndexOf(EMPTY_SLICE, utf8Slice("test"), -1);

        // pattern larger than data
        assertLastIndexOf(utf8Slice("ab"), utf8Slice("abc"), -1);

        // with offset
        assertLastIndexOf(utf8Slice("this-test-is-a-test"), utf8Slice("test"), 14, 5);
        assertLastIndexOf(utf8Slice("this-test-is-a-test"), utf8Slice("test"), 5, 5);
        assertLastIndexOf(utf8Slice("this-test-is-a-test"), utf8Slice("test"), 4, -1);
        assertLastIndexOf(utf8Slice("test"), utf8Slice("no"), -1, -1);

        // empty pattern with offset
        assertLastIndexOf(utf8Slice("test"), EMPTY_SLICE, 2, 2);
        assertLastIndexOf(utf8Slice("test"), EMPTY_SLICE, 10, 4);
    }

    @Test
    public void testIndexOfByte()
    {
        Slice slice = utf8Slice("appleappleappleappleappleappleappleappleappleappleappleappleappleappleapple!");

        assertThat(slice.indexOfByte((byte) 'a')).isEqualTo(0);
        assertThat(slice.indexOfByte((byte) 'p')).isEqualTo(1);
        assertThat(slice.indexOfByte((byte) 'e')).isEqualTo(4);
        assertThat(slice.indexOfByte((byte) 'x')).isEqualTo(-1);

        assertThat(slice.indexOfByte('a')).isEqualTo(0);
        assertThat(slice.indexOfByte('p')).isEqualTo(1);
        assertThat(slice.indexOfByte('e')).isEqualTo(4);
        assertThat(slice.indexOfByte('x')).isEqualTo(-1);
        assertThat(slice.indexOfByte('!')).isEqualTo(slice.length() - 1);

        assertThatThrownBy(() -> slice.indexOfByte(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> slice.indexOfByte(-123)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> slice.indexOfByte(256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> slice.indexOfByte(500)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testIndexOfByteInRegion()
    {
        Slice slice = utf8Slice("appleappleappleappleappleappleappleappleappleappleappleappleappleappleapple!");

        assertThat(slice.indexOfByte((byte) 'a', 0, slice.length())).isEqualTo(0);
        assertThat(slice.indexOfByte((byte) 'a', 1, slice.length() - 1)).isEqualTo(5);
        assertThat(slice.indexOfByte((byte) 'e', 5, 20)).isEqualTo(9);
        assertThat(slice.indexOfByte((byte) '!', 0, slice.length())).isEqualTo(slice.length() - 1);

        // byte exists in the slice, but not within the region
        assertThat(slice.indexOfByte((byte) '!', 0, slice.length() - 1)).isEqualTo(-1);
        assertThat(slice.indexOfByte((byte) 'a', 1, 4)).isEqualTo(-1);

        // empty region
        assertThat(slice.indexOfByte((byte) 'a', 0, 0)).isEqualTo(-1);
        assertThat(slice.indexOfByte((byte) 'a', slice.length(), 0)).isEqualTo(-1);

        // int overload
        assertThat(slice.indexOfByte('a', 1, slice.length() - 1)).isEqualTo(5);
        assertThat(slice.indexOfByte('x', 0, slice.length())).isEqualTo(-1);

        assertThatThrownBy(() -> slice.indexOfByte(-1, 0, slice.length())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> slice.indexOfByte(256, 0, slice.length())).isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> slice.indexOfByte((byte) 'a', -1, 4)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfByte((byte) 'a', 0, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfByte((byte) 'a', 1, slice.length())).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfByte((byte) 'a', slice.length() + 1, 0)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testIndexOfAnyByte()
    {
        Slice slice = utf8Slice("appleappleappleappleappleappleappleappleappleappleappleappleappleappleapple!");

        assertThat(slice.indexOfAnyByte((byte) 'p', (byte) 'a', 0)).isEqualTo(0);
        assertThat(slice.indexOfAnyByte((byte) 'l', (byte) 'e', 0)).isEqualTo(3);
        assertThat(slice.indexOfAnyByte((byte) 'e', (byte) 'l', 0)).isEqualTo(3);
        assertThat(slice.indexOfAnyByte((byte) 'x', (byte) 'e', 0)).isEqualTo(4);
        assertThat(slice.indexOfAnyByte((byte) 'x', (byte) 'y', 0)).isEqualTo(-1);

        // same byte twice behaves like indexOfByte
        assertThat(slice.indexOfAnyByte((byte) 'e', (byte) 'e', 0)).isEqualTo(4);

        // offset skips earlier occurrences, and the result is absolute
        assertThat(slice.indexOfAnyByte((byte) 'a', (byte) 'p', 1)).isEqualTo(1);
        assertThat(slice.indexOfAnyByte((byte) 'a', (byte) 'l', 4)).isEqualTo(5);
        assertThat(slice.indexOfAnyByte((byte) 'x', (byte) '!', 40)).isEqualTo(slice.length() - 1);
        assertThat(slice.indexOfAnyByte((byte) 'a', (byte) 'p', slice.length() - 1)).isEqualTo(-1);
        assertThat(slice.indexOfAnyByte((byte) 'a', (byte) 'p', slice.length())).isEqualTo(-1);

        // matches agree with a brute force scan for every offset, in and out of the vectorized loop
        for (int offset = 0; offset <= slice.length(); offset++) {
            for (byte first : new byte[] {'a', 'e', '!', 'x'}) {
                for (byte second : new byte[] {'a', 'l', '!', 'x'}) {
                    int expected = -1;
                    for (int index = offset; index < slice.length(); index++) {
                        byte current = slice.getByte(index);
                        if (current == first || current == second) {
                            expected = index;
                            break;
                        }
                    }
                    assertThat(slice.indexOfAnyByte(first, second, offset)).isEqualTo(expected);
                }
            }
        }

        // bytes with the high bit set, which stress the SWAR borrow propagation
        Slice highBits = Slices.wrappedBuffer(new byte[] {0x00, (byte) 0x80, 0x7f, (byte) 0xff, 0x01, (byte) 0x80, 0x00, 0x00, (byte) 0xff, 0x01});
        assertThat(highBits.indexOfAnyByte((byte) 0xff, (byte) 0x80, 0)).isEqualTo(1);
        assertThat(highBits.indexOfAnyByte((byte) 0xff, (byte) 0x80, 2)).isEqualTo(3);
        assertThat(highBits.indexOfAnyByte((byte) 0x00, (byte) 0x7f, 0)).isEqualTo(0);
        assertThat(highBits.indexOfAnyByte((byte) 0x01, (byte) 0x7f, 3)).isEqualTo(4);
        assertThat(highBits.indexOfAnyByte((byte) 0x7f, (byte) 0x7f, 3)).isEqualTo(-1);

        assertThatThrownBy(() -> slice.indexOfAnyByte((byte) 'a', (byte) 'p', -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> slice.indexOfAnyByte((byte) 'a', (byte) 'p', slice.length() + 1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testSearchVectorBoundaries()
    {
        Random random = new Random(42);
        byte[] alphabet = {(byte) 'a', (byte) 'b', (byte) 'c', (byte) 0x80, (byte) 0xFF};
        byte absent = (byte) 'Z';
        int[] offsets = {0, 1, 7, 15, 31};
        int[] lengths = {0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 127, 128, 129, 255, 256, 257, 320, 400};

        for (int offset : offsets) {
            for (int length : lengths) {
                byte[] buffer = new byte[offset + length + 32];
                // Fill guard bytes with alphabet values (and absent on separate check) to catch over-reads
                Arrays.fill(buffer, (byte) 0xFF);
                for (int i = 0; i < length; i++) {
                    buffer[offset + i] = alphabet[random.nextInt(alphabet.length)];
                }
                Slice view = Slices.wrappedBuffer(buffer, offset, length);

                // Compare byte searches against brute-force at every offset / fromIndex
                for (byte target : new byte[] {(byte) 'a', (byte) 0x80, (byte) 0xFF, absent}) {
                    for (int pos = 0; pos <= length; pos++) {
                        int expected = bruteForceIndexOfByte(buffer, offset, length, target, pos);
                        assertThat(view.indexOfByte(target, pos, length - pos))
                                .describedAs("indexOfByte target=%d offset=%d length=%d pos=%d", target & 0xFF, offset, length, pos)
                                .isEqualTo(expected);
                        if (pos == 0) {
                            assertThat(view.indexOfByte(target))
                                    .describedAs("indexOfByte(all) target=%d offset=%d length=%d", target & 0xFF, offset, length)
                                    .isEqualTo(expected);
                        }
                    }
                    for (int from = -1; from <= length + 2; from++) {
                        int expected = bruteForceLastIndexOfByte(buffer, offset, length, target, from);
                        assertThat(view.lastIndexOfByte(target, from))
                                .describedAs("lastIndexOfByte target=%d offset=%d length=%d from=%d", target & 0xFF, offset, length, from)
                                .isEqualTo(expected);
                    }
                }

                byte[][] pairs = {{(byte) 'a', (byte) 0xFF}, {(byte) 0x80, absent}, {absent, (byte) 'c'}};
                for (byte[] pair : pairs) {
                    for (int pos = 0; pos <= length; pos++) {
                        int expected = bruteForceIndexOfAnyByte(buffer, offset, length, pair[0], pair[1], pos);
                        assertThat(view.indexOfAnyByte(pair[0], pair[1], pos))
                                .describedAs("indexOfAnyByte first=%d second=%d offset=%d length=%d pos=%d", pair[0] & 0xFF, pair[1] & 0xFF, offset, length, pos)
                                .isEqualTo(expected);
                    }
                }

                // Pattern searches with nonzero-offset pattern views, multiple matches, and straddling end patterns
                for (int patternLength : new int[] {1, 2, 3, 4, 8, 16}) {
                    byte[] patternBacking = new byte[patternLength + 10];
                    Arrays.fill(patternBacking, absent);
                    int patOffset = 5;
                    for (int i = 0; i < patternLength; i++) {
                        patternBacking[patOffset + i] = alphabet[random.nextInt(alphabet.length)];
                    }
                    Slice pattern = Slices.wrappedBuffer(patternBacking, patOffset, patternLength);
                    assertPatternMatchesBruteForce(view, buffer, offset, length, pattern, patternBacking, patOffset, patternLength, "random");

                    // Plant the pattern straddling the view end (starts inside view, finishes in guard bytes)
                    if (length >= 1 && patternLength >= 2) {
                        byte[] straddleBuf = buffer.clone();
                        int straddleStart = offset + length - 1;
                        System.arraycopy(patternBacking, patOffset, straddleBuf, straddleStart, patternLength);
                        Slice straddleView = Slices.wrappedBuffer(straddleBuf, offset, length);
                        assertPatternMatchesBruteForce(straddleView, straddleBuf, offset, length, pattern, patternBacking, patOffset, patternLength, "straddle");
                    }
                }

                // All-'a' data searched for "ab" and "a..b" catches a dropped last-byte filter in SliceVector.indexOf
                byte[] uniformBuf = new byte[offset + length + 32];
                Arrays.fill(uniformBuf, (byte) 'b');
                Arrays.fill(uniformBuf, offset, offset + length, (byte) 'a');
                Slice uniformView = Slices.wrappedBuffer(uniformBuf, offset, length);
                for (Slice pat : List.of(utf8Slice("ab"), utf8Slice("aaab"), utf8Slice("aaaaaaaaaaaaaaab"))) {
                    byte[] patBytes = pat.getBytes();
                    assertPatternMatchesBruteForce(uniformView, uniformBuf, offset, length, pat, patBytes, 0, patBytes.length, "uniform");
                }
            }
        }

        // Verify lastIndexOfByte clamps fromIndex past view end instead of reading backing array after the view
        byte[] backing = "aaaaZ".getBytes(UTF_8);
        Slice prefix = Slices.wrappedBuffer(backing, 0, 4);
        assertThat(prefix.lastIndexOfByte((byte) 'Z', 4)).isEqualTo(-1);
        assertThat(prefix.lastIndexOfByte((byte) 'Z', 100)).isEqualTo(-1);
        assertThat(prefix.lastIndexOfByte((byte) 'a', 100)).isEqualTo(3);
    }

    private static void assertPatternMatchesBruteForce(
            Slice view,
            byte[] buffer,
            int offset,
            int length,
            Slice pattern,
            byte[] patBuf,
            int patOffset,
            int patLen,
            String kind)
    {
        if (length <= 70) {
            for (int searchOffset = 0; searchOffset <= length; searchOffset++) {
                int expected = bruteForceIndexOf(buffer, offset, length, patBuf, patOffset, patLen, searchOffset);
                assertThat(view.indexOf(pattern, searchOffset))
                        .describedAs("indexOf(%s) patLen=%d offset=%d length=%d searchOffset=%d", kind, patLen, offset, length, searchOffset)
                        .isEqualTo(expected);
            }
            return;
        }
        for (int searchOffset : new int[] {0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 31, 32, 63, 64, length / 2, length - patLen, length - 1, length}) {
            if (searchOffset < 0 || searchOffset > length) {
                continue;
            }
            int expected = bruteForceIndexOf(buffer, offset, length, patBuf, patOffset, patLen, searchOffset);
            assertThat(view.indexOf(pattern, searchOffset))
                    .describedAs("indexOf(%s) patLen=%d offset=%d length=%d searchOffset=%d", kind, patLen, offset, length, searchOffset)
                    .isEqualTo(expected);
        }
    }

    private static int bruteForceIndexOfByte(byte[] buffer, int offset, int length, byte target, int pos)
    {
        for (int i = pos; i < length; i++) {
            if (buffer[offset + i] == target) {
                return i;
            }
        }
        return -1;
    }

    private static int bruteForceIndexOfAnyByte(byte[] buffer, int offset, int length, byte first, byte second, int pos)
    {
        for (int i = pos; i < length; i++) {
            byte b = buffer[offset + i];
            if (b == first || b == second) {
                return i;
            }
        }
        return -1;
    }

    private static int bruteForceLastIndexOfByte(byte[] buffer, int offset, int length, byte target, int fromIndex)
    {
        if (length == 0 || fromIndex < 0) {
            return -1;
        }
        for (int i = Math.min(fromIndex, length - 1); i >= 0; i--) {
            if (buffer[offset + i] == target) {
                return i;
            }
        }
        return -1;
    }

    private static int bruteForceIndexOf(byte[] buffer, int offset, int length, byte[] pat, int patOffset, int patLen, int searchOffset)
    {
        if (length == 0 || searchOffset < 0 || searchOffset >= length) {
            return -1;
        }
        if (patLen == 0) {
            return searchOffset;
        }
        int last = length - patLen;
        for (int i = searchOffset; i <= last; i++) {
            if (Arrays.equals(buffer, offset + i, offset + i + patLen, pat, patOffset, patOffset + patLen)) {
                return i;
            }
        }
        return -1;
    }

    @Test
    public void testLastIndexOfByte()
    {
        Slice slice = utf8Slice("appleappleappleappleappleappleappleappleappleappleappleappleappleappleapple!");

        assertThat(slice.lastIndexOfByte((byte) 'a', slice.length() - 1)).isEqualTo(70);
        assertThat(slice.lastIndexOfByte((byte) 'p', slice.length() - 1)).isEqualTo(72);
        assertThat(slice.lastIndexOfByte((byte) 'e', slice.length() - 1)).isEqualTo(74);
        assertThat(slice.lastIndexOfByte((byte) '!', slice.length() - 1)).isEqualTo(slice.length() - 1);
        assertThat(slice.lastIndexOfByte((byte) 'x', slice.length() - 1)).isEqualTo(-1);

        assertThat(slice.lastIndexOfByte((byte) 'a', 0)).isEqualTo(0);
        assertThat(slice.lastIndexOfByte((byte) 'a', 4)).isEqualTo(0);
        assertThat(slice.lastIndexOfByte((byte) 'a', 5)).isEqualTo(5);
        assertThat(slice.lastIndexOfByte((byte) 'a', 10)).isEqualTo(10);

        assertThat(slice.lastIndexOfByte((byte) 'e', 3)).isEqualTo(-1);
        assertThat(slice.lastIndexOfByte((byte) 'e', 4)).isEqualTo(4);

        assertThat(slice.lastIndexOfByte((byte) 'a', -1)).isEqualTo(-1);

        Slice single = utf8Slice("x");
        assertThat(single.lastIndexOfByte((byte) 'x', 0)).isEqualTo(0);
        assertThat(single.lastIndexOfByte((byte) 'y', 0)).isEqualTo(-1);

        assertThat(EMPTY_SLICE.lastIndexOfByte((byte) 'a', 0)).isEqualTo(-1);

        Slice shortSlice = utf8Slice("abcdefg");
        assertThat(shortSlice.lastIndexOfByte((byte) 'a', 6)).isEqualTo(0);
        assertThat(shortSlice.lastIndexOfByte((byte) 'g', 6)).isEqualTo(6);
        assertThat(shortSlice.lastIndexOfByte((byte) 'd', 6)).isEqualTo(3);

        Slice eightBytes = utf8Slice("abcdefgh");
        assertThat(eightBytes.lastIndexOfByte((byte) 'a', 7)).isEqualTo(0);
        assertThat(eightBytes.lastIndexOfByte((byte) 'h', 7)).isEqualTo(7);
        assertThat(eightBytes.lastIndexOfByte((byte) 'd', 7)).isEqualTo(3);
        assertThat(eightBytes.lastIndexOfByte((byte) 'a', 3)).isEqualTo(0);

        Slice nineBytes = utf8Slice("abcdefghi");
        assertThat(nineBytes.lastIndexOfByte((byte) 'a', 8)).isEqualTo(0);
        assertThat(nineBytes.lastIndexOfByte((byte) 'i', 8)).isEqualTo(8);
        assertThat(nineBytes.lastIndexOfByte((byte) 'b', 8)).isEqualTo(1);

        Slice sixteenBytes = utf8Slice("abcdefghijklmnop");
        assertThat(sixteenBytes.lastIndexOfByte((byte) 'a', 15)).isEqualTo(0);
        assertThat(sixteenBytes.lastIndexOfByte((byte) 'p', 15)).isEqualTo(15);
        assertThat(sixteenBytes.lastIndexOfByte((byte) 'i', 15)).isEqualTo(8);
        assertThat(sixteenBytes.lastIndexOfByte((byte) 'i', 7)).isEqualTo(-1);

        Slice repeated = utf8Slice("aaaaaaaabbbbbbbbaaaaaaaa");
        assertThat(repeated.lastIndexOfByte((byte) 'a', 22)).isEqualTo(22);
        assertThat(repeated.lastIndexOfByte((byte) 'a', 15)).isEqualTo(7);
        assertThat(repeated.lastIndexOfByte((byte) 'a', 10)).isEqualTo(7);
        assertThat(repeated.lastIndexOfByte((byte) 'a', 8)).isEqualTo(7);
        assertThat(repeated.lastIndexOfByte((byte) 'b', 15)).isEqualTo(15);
        assertThat(repeated.lastIndexOfByte((byte) 'b', 7)).isEqualTo(-1);
    }

    @Test
    public void testToByteBuffer()
    {
        byte[] original = "hello world".getBytes(UTF_8);

        Slice slice = allocate(original.length);
        slice.setBytes(0, original);
        assertThat(slice.getBytes()).isEqualTo(original);

        assertThat(getBytes(slice.toByteBuffer())).isEqualTo(original);

        assertToByteBuffer(slice, original);
    }

    @Test
    public void testToByteBufferEmpty()
    {
        ByteBuffer buffer = allocate(0).toByteBuffer();
        assertThat(buffer.position()).isEqualTo(0);
        assertThat(buffer.remaining()).isEqualTo(0);
    }

    private static void assertToByteBuffer(Slice slice, byte[] original)
    {
        for (int index = 0; index < original.length; index++) {
            for (int length = 0; length < (original.length - index); length++) {
                byte[] actual = getBytes(slice.toByteBuffer(index, length));
                byte[] expected = Arrays.copyOfRange(original, index, index + length);
                assertThat(actual).isEqualTo(expected);
            }
        }
    }

    private static byte[] getBytes(ByteBuffer buffer)
    {
        assertThat(buffer.position()).isEqualTo(0);
        byte[] data = new byte[buffer.remaining()];
        buffer.get(data);
        return data;
    }

    protected Slice allocate(int size)
    {
        return Slices.allocate(size);
    }
}
