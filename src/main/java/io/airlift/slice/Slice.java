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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static io.airlift.slice.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.SIZE_OF_BYTE;
import static io.airlift.slice.SizeOf.SIZE_OF_DOUBLE;
import static io.airlift.slice.SizeOf.SIZE_OF_FLOAT;
import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.SIZE_OF_SHORT;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.Long.numberOfLeadingZeros;
import static java.lang.Long.numberOfTrailingZeros;
import static java.lang.invoke.MethodHandles.byteArrayViewVarHandle;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

public final class Slice
        implements Comparable<Slice>
{
    private static final int INSTANCE_SIZE = instanceSize(Slice.class);
    private static final ByteBuffer EMPTY_BYTE_BUFFER = ByteBuffer.allocate(0);

    private static final VarHandle SHORT_HANDLE = byteArrayViewVarHandle(short[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_HANDLE = byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG_HANDLE = byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    private static final VarHandle FLOAT_HANDLE = byteArrayViewVarHandle(float[].class, LITTLE_ENDIAN);
    private static final VarHandle DOUBLE_HANDLE = byteArrayViewVarHandle(double[].class, LITTLE_ENDIAN);

    // Do not move this field above the constants used in the empty constructor
    static final Slice EMPTY_SLICE = new Slice();
    // Search methods fall back to SWAR when jdk.incubator.vector is absent so callers
    // that never validate UTF-8 do not require the incubator module.
    private static final boolean HAS_VECTOR_API = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();
    // Minimum byte count (or candidate positions for indexOf) handed to SliceVector (width of SPECIES_128)
    private static final int VECTOR_SEARCH_THRESHOLD = 16;

    private final byte[] base;

    private final int baseOffset;

    /**
     * Size of the slice
     */
    private final int size;

    /**
     * Bytes retained by the slice
     */
    private final long retainedSize;

    private int hash;

    /**
     * This is only used to create the EMPTY_SLICE constant.
     */
    private Slice()
    {
        // Since this is used to create a constant in this class, be careful to not use
        // other uninitialized constants.
        this.base = new byte[0];
        this.baseOffset = 0;
        this.size = 0;
        this.retainedSize = INSTANCE_SIZE;
    }

    /**
     * Creates a slice over the specified array.
     */
    Slice(byte[] base)
    {
        requireNonNull(base, "base is null");
        if (base.length == 0) {
            throw new IllegalArgumentException("Empty array");
        }
        this.base = base;
        this.baseOffset = 0;
        this.size = base.length;
        this.retainedSize = INSTANCE_SIZE + sizeOf(base);
    }

    /**
     * Creates a slice over the specified array range.
     *
     * @param offset the array position at which the slice begins
     * @param length the number of array positions to include in the slice
     */
    Slice(byte[] base, int offset, int length)
    {
        requireNonNull(base, "base is null");
        if (base.length == 0) {
            throw new IllegalArgumentException("Empty array");
        }
        checkFromIndexSize(offset, length, base.length);

        this.base = base;
        this.baseOffset = offset;
        this.size = length;
        this.retainedSize = INSTANCE_SIZE + sizeOf(base);
    }

    /**
     * Creates a view of an existing slice. The caller has already checked the range
     * against that slice, so nothing is validated here.
     */
    Slice(byte[] base, int baseOffset, int size, long retainedSize)
    {
        this.base = base;
        this.baseOffset = baseOffset;
        this.size = size;
        // INSTANCE_SIZE is not included, as the caller is responsible for including it.
        this.retainedSize = retainedSize;
    }

    /**
     * Same check as {@code checkFromIndexSize(index, width, length)} for the width of a primitive.
     * {@code checkIndex} compiles to a range check that loops hoist or eliminate, which the sign
     * test in {@code checkFromIndexSize} prevents.
     */
    private static void checkIndexSize(int index, int width, int length)
    {
        try {
            checkIndex(index, length - width + 1);
        }
        catch (IndexOutOfBoundsException e) {
            // fails the same way, but reports the range that was asked for
            checkFromIndexSize(index, width, length);
            throw e;
        }
    }

    /**
     * Length of this slice.
     */
    public int length()
    {
        return size;
    }

    /**
     * Approximate number of bytes retained by this slice.
     */
    public long getRetainedSize()
    {
        return retainedSize;
    }

    /**
     * A slice is considered compact if the base object is an array, and it contains the whole array.
     * As a result, it cannot be a view of a bigger slice.
     */
    public boolean isCompact()
    {
        return baseOffset == 0 && size == base.length;
    }

    /**
     * Returns the byte array wrapped by this Slice. Callers should also take care to use {@link Slice#byteArrayOffset()}
     * since the contents of this Slice may not start at array index 0.
     */
    @SuppressFBWarnings("EI_EXPOSE_REP")
    public byte[] byteArray()
    {
        return base;
    }

    /**
     * Returns the start index the content of this slice within the byte array wrapped by this slice.
     */
    public int byteArrayOffset()
    {
        return baseOffset;
    }

    /**
     * Fill the slice with the specified value;
     */
    public void fill(byte value)
    {
        Arrays.fill(base, baseOffset, baseOffset + size, value);
    }

    /**
     * Fill the slice with zeros;
     */
    public void clear()
    {
        clear(0, size);
    }

    public void clear(int offset, int length)
    {
        Arrays.fill(base, baseOffset + offset, baseOffset + offset + length, (byte) 0);
    }

    /**
     * Gets a byte at the specified absolute {@code index} in this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 1} is greater than {@code this.length()}
     */
    public byte getByte(int index)
    {
        checkIndexSize(index, SIZE_OF_BYTE, length());
        return getByteUnchecked(index);
    }

    public byte getByteUnchecked(int index)
    {
        return base[baseOffset + index];
    }

    /**
     * Gets an unsigned byte at the specified absolute {@code index} in this
     * buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 1} is greater than {@code this.length()}
     */
    public short getUnsignedByte(int index)
    {
        return (short) (getByte(index) & 0xFF);
    }

    /**
     * Gets a 16-bit short integer at the specified absolute {@code index} in
     * this slice.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 2} is greater than {@code this.length()}
     */
    public short getShort(int index)
    {
        checkIndexSize(index, SIZE_OF_SHORT, length());
        return getShortUnchecked(index);
    }

    public short getShortUnchecked(int index)
    {
        return (short) SHORT_HANDLE.get(base, baseOffset + index);
    }

    /**
     * Gets an unsigned 16-bit short integer at the specified absolute {@code index}
     * in this slice.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 2} is greater than {@code this.length()}
     */
    public int getUnsignedShort(int index)
    {
        return getShort(index) & 0xFFFF;
    }

    /**
     * Gets a 32-bit integer at the specified absolute {@code index} in
     * this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 4} is greater than {@code this.length()}
     */
    public int getInt(int index)
    {
        checkIndexSize(index, SIZE_OF_INT, length());
        return getIntUnchecked(index);
    }

    public int getIntUnchecked(int index)
    {
        return (int) INT_HANDLE.get(base, baseOffset + index);
    }

    /**
     * Gets an unsigned 32-bit integer at the specified absolute {@code index} in
     * this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 4} is greater than {@code this.length()}
     */
    public long getUnsignedInt(int index)
    {
        return getInt(index) & 0xFFFFFFFFL;
    }

    /**
     * Gets a 64-bit long integer at the specified absolute {@code index} in
     * this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 8} is greater than {@code this.length()}
     */
    public long getLong(int index)
    {
        checkIndexSize(index, SIZE_OF_LONG, length());
        return getLongUnchecked(index);
    }

    public long getLongUnchecked(int index)
    {
        return (long) LONG_HANDLE.get(base, baseOffset + index);
    }

    /**
     * Gets a 32-bit float at the specified absolute {@code index} in
     * this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 4} is greater than {@code this.length()}
     */
    public float getFloat(int index)
    {
        checkIndexSize(index, SIZE_OF_FLOAT, length());
        return getFloatUnchecked(index);
    }

    public float getFloatUnchecked(int index)
    {
        return (float) FLOAT_HANDLE.get(base, baseOffset + index);
    }

    /**
     * Gets a 64-bit double at the specified absolute {@code index} in
     * this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 8} is greater than {@code this.length()}
     */
    public double getDouble(int index)
    {
        checkIndexSize(index, SIZE_OF_DOUBLE, length());
        return getDoubleUnchecked(index);
    }

    public double getDoubleUnchecked(int index)
    {
        return (double) DOUBLE_HANDLE.get(base, baseOffset + index);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length()} is greater than {@code this.length()}
     */
    public void getBytes(int index, Slice destination)
    {
        getBytes(index, destination, 0, destination.length());
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of bytes to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length()}
     */
    public void getBytes(int index, Slice destination, int destinationIndex, int length)
    {
        checkFromIndexSize(destinationIndex, length, destination.length());
        checkFromIndexSize(index, length, length());

        System.arraycopy(base, baseOffset + index, destination.base, destination.baseOffset + destinationIndex, length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getBytes(int index, byte[] destination)
    {
        getBytes(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of bytes to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getBytes(int index, byte[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        System.arraycopy(base, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Returns a copy of this buffer as a byte array.
     */
    public byte[] getBytes()
    {
        return getBytes(0, length());
    }

    /**
     * Returns a copy of this buffer as a byte array.
     *
     * @param index the absolute index to start at
     * @param length the number of bytes to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public byte[] getBytes(int index, int length)
    {
        byte[] bytes = new byte[length];
        getBytes(index, bytes, 0, length);
        return bytes;
    }

    /**
     * Transfers a portion of data from this slice into the specified stream starting at the
     * specified absolute {@code index}.
     *
     * @param length the number of bytes to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * if {@code index + length} is greater than
     * {@code this.length()}
     * @throws java.io.IOException if the specified stream threw an exception during I/O
     */
    public void getBytes(int index, OutputStream out, int length)
            throws IOException
    {
        checkFromIndexSize(index, length, length());
        out.write(byteArray(), byteArrayOffset() + index, length);
    }

    /**
     * Returns a copy of this buffer as a short array.
     *
     * @param index the absolute index to start at
     * @param length the number of shorts to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public short[] getShorts(int index, int length)
    {
        short[] shorts = new short[length];
        getShorts(index, shorts, 0, length);
        return shorts;
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getShorts(int index, short[] destination)
    {
        getShorts(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of shorts to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getShorts(int index, short[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length * Short.BYTES, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(segment, ValueLayout.JAVA_SHORT_UNALIGNED, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Returns a copy of this buffer as an int array.
     *
     * @param index the absolute index to start at
     * @param length the number of ints to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public int[] getInts(int index, int length)
    {
        int[] ints = new int[length];
        getInts(index, ints, 0, length);
        return ints;
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getInts(int index, int[] destination)
    {
        getInts(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of ints to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getInts(int index, int[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length * Integer.BYTES, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(segment, ValueLayout.JAVA_INT_UNALIGNED, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Returns a copy of this buffer as a long array.
     *
     * @param index the absolute index to start at
     * @param length the number of longs to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public long[] getLongs(int index, int length)
    {
        long[] longs = new long[length];
        getLongs(index, longs, 0, length);
        return longs;
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getLongs(int index, long[] destination)
    {
        getLongs(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of longs to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getLongs(int index, long[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length * Long.BYTES, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(segment, ValueLayout.JAVA_LONG_UNALIGNED, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Returns a copy of this buffer as a float array.
     *
     * @param index the absolute index to start at
     * @param length the number of floats to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public float[] getFloats(int index, int length)
    {
        float[] floats = new float[length];
        getFloats(index, floats, 0, length);
        return floats;
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getFloats(int index, float[] destination)
    {
        getFloats(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of floats to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getFloats(int index, float[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length * Float.BYTES, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(segment, ValueLayout.JAVA_FLOAT_UNALIGNED, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Returns a copy of this buffer as a double array.
     *
     * @param index the absolute index to start at
     * @param length the number of doubles to return
     * @throws IndexOutOfBoundsException if the specified {@code index} is less then {@code 0},
     * or if the specified {@code index + length} is greater than {@code this.length()}
     */
    public double[] getDoubles(int index, int length)
    {
        double[] doubles = new double[length];
        getDoubles(index, doubles, 0, length);
        return doubles;
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + destination.length} is greater than {@code this.length()}
     */
    public void getDoubles(int index, double[] destination)
    {
        getDoubles(index, destination, 0, destination.length);
    }

    /**
     * Transfers a portion of data from this slice into the specified destination starting at
     * the specified absolute {@code index}.
     *
     * @param destinationIndex the first index of the destination
     * @param length the number of doubles to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code destinationIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code destinationIndex + length} is greater than
     * {@code destination.length}
     */
    public void getDoubles(int index, double[] destination, int destinationIndex, int length)
    {
        checkFromIndexSize(index, length * Double.BYTES, length());
        checkFromIndexSize(destinationIndex, length, destination.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(segment, ValueLayout.JAVA_DOUBLE_UNALIGNED, baseOffset + index, destination, destinationIndex, length);
    }

    /**
     * Sets the specified byte at the specified absolute {@code index} in this
     * buffer.  The 24 high-order bits of the specified value are ignored.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 1} is greater than {@code this.length()}
     */
    public void setByte(int index, int value)
    {
        checkIndexSize(index, SIZE_OF_BYTE, length());
        setByteUnchecked(index, value);
    }

    void setByteUnchecked(int index, int value)
    {
        base[baseOffset + index] = (byte) (value & 0xFF);
    }

    /**
     * Sets the specified 16-bit short integer at the specified absolute
     * {@code index} in this buffer.  The 16 high-order bits of the specified
     * value are ignored.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 2} is greater than {@code this.length()}
     */
    public void setShort(int index, int value)
    {
        checkIndexSize(index, SIZE_OF_SHORT, length());
        setShortUnchecked(index, value);
    }

    void setShortUnchecked(int index, int value)
    {
        SHORT_HANDLE.set(base, baseOffset + index, (short) (value & 0xFFFF));
    }

    /**
     * Sets the specified 32-bit integer at the specified absolute
     * {@code index} in this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 4} is greater than {@code this.length()}
     */
    public void setInt(int index, int value)
    {
        checkIndexSize(index, SIZE_OF_INT, length());
        setIntUnchecked(index, value);
    }

    void setIntUnchecked(int index, int value)
    {
        INT_HANDLE.set(base, baseOffset + index, value);
    }

    /**
     * Sets the specified 64-bit long integer at the specified absolute
     * {@code index} in this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 8} is greater than {@code this.length()}
     */
    public void setLong(int index, long value)
    {
        checkIndexSize(index, SIZE_OF_LONG, length());
        setLongUnchecked(index, value);
    }

    void setLongUnchecked(int index, long value)
    {
        LONG_HANDLE.set(base, baseOffset + index, value);
    }

    /**
     * Sets the specified 32-bit float at the specified absolute
     * {@code index} in this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 4} is greater than {@code this.length()}
     */
    public void setFloat(int index, float value)
    {
        checkIndexSize(index, SIZE_OF_FLOAT, length());
        setFloatUnchecked(index, value);
    }

    void setFloatUnchecked(int index, float value)
    {
        FLOAT_HANDLE.set(base, baseOffset + index, value);
    }

    /**
     * Sets the specified 64-bit double at the specified absolute
     * {@code index} in this buffer.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0} or
     * {@code index + 8} is greater than {@code this.length()}
     */
    public void setDouble(int index, double value)
    {
        checkIndexSize(index, SIZE_OF_DOUBLE, length());
        setDoubleUnchecked(index, value);
    }

    void setDoubleUnchecked(int index, double value)
    {
        DOUBLE_HANDLE.set(base, baseOffset + index, value);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length()} is greater than {@code this.length()}
     */
    public void setBytes(int index, Slice source)
    {
        setBytes(index, source, 0, source.length());
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @param sourceIndex the first index of the source
     * @param length the number of bytes to transfer
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than
     * {@code source.length()}
     */
    public void setBytes(int index, Slice source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length());

        System.arraycopy(source.base, source.baseOffset + sourceIndex, base, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setBytes(int index, byte[] source)
    {
        setBytes(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setBytes(int index, byte[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);
        System.arraycopy(source, sourceIndex, base, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified input stream into this slice starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setBytes(int index, InputStream in, int length)
            throws IOException
    {
        checkFromIndexSize(index, length, length());
        byte[] bytes = byteArray();
        int offset = byteArrayOffset() + index;
        while (length > 0) {
            int bytesRead = in.read(bytes, offset, length);
            if (bytesRead < 0) {
                throw new IndexOutOfBoundsException("End of stream");
            }
            length -= bytesRead;
            offset += bytesRead;
        }
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setShorts(int index, short[] source)
    {
        setShorts(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setShorts(int index, short[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(source, sourceIndex, segment, ValueLayout.JAVA_SHORT_UNALIGNED, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setInts(int index, int[] source)
    {
        setInts(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setInts(int index, int[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(source, sourceIndex, segment, ValueLayout.JAVA_INT_UNALIGNED, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setLongs(int index, long[] source)
    {
        setLongs(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setLongs(int index, long[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(source, sourceIndex, segment, ValueLayout.JAVA_LONG_UNALIGNED, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setFloats(int index, float[] source)
    {
        setFloats(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setFloats(int index, float[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(source, sourceIndex, segment, ValueLayout.JAVA_FLOAT_UNALIGNED, baseOffset + index, length);
    }

    /**
     * Transfers data from the specified slice into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0}, or
     * if {@code index + source.length} is greater than {@code this.length()}
     */
    public void setDoubles(int index, double[] source)
    {
        setDoubles(index, source, 0, source.length);
    }

    /**
     * Transfers data from the specified array into this buffer starting at
     * the specified absolute {@code index}.
     *
     * @throws IndexOutOfBoundsException if the specified {@code index} is less than {@code 0},
     * if the specified {@code sourceIndex} is less than {@code 0},
     * if {@code index + length} is greater than
     * {@code this.length()}, or
     * if {@code sourceIndex + length} is greater than {@code source.length}
     */
    public void setDoubles(int index, double[] source, int sourceIndex, int length)
    {
        checkFromIndexSize(index, length, length());
        checkFromIndexSize(sourceIndex, length, source.length);

        MemorySegment segment = MemorySegment.ofArray(base);
        MemorySegment.copy(source, sourceIndex, segment, ValueLayout.JAVA_DOUBLE_UNALIGNED, baseOffset + index, length);
    }

    /**
     * Returns a slice of this buffer's sub-region. Modifying the content of
     * the returned buffer, or this buffer affects each other's content.
     */
    public Slice slice(int index, int length)
    {
        if ((index == 0) && (length == length())) {
            return this;
        }
        checkFromIndexSize(index, length, length());
        if (length == 0) {
            return Slices.EMPTY_SLICE;
        }

        return new Slice(base, baseOffset + index, length, retainedSize);
    }

    /**
     * Returns a copy of this buffer's sub-region. Modifying the content of
     * the returned buffer does not affect this buffer, and vice versa.
     */
    public Slice copy()
    {
        if (size == 0) {
            return Slices.EMPTY_SLICE;
        }
        return new Slice(Arrays.copyOfRange(base, baseOffset, baseOffset + size));
    }

    /**
     * Returns a copy of the specified region. Modifying the content of
     * the returned buffer does not affect this buffer, and vice versa.
     */
    public Slice copy(int index, int length)
    {
        checkFromIndexSize(index, length, size);
        if (length == 0) {
            return Slices.EMPTY_SLICE;
        }
        return new Slice(Arrays.copyOfRange(base, baseOffset + index, baseOffset + index + length));
    }

    public int indexOfByte(int b)
    {
        checkArgument((b >> Byte.SIZE) == 0, "byte value out of range");
        return indexOfByte((byte) b);
    }

    public int indexOfByte(byte b)
    {
        return indexOfByteUnchecked(b, 0, size);
    }

    /**
     * Returns the index of the first occurrence of the byte within the specified
     * region of this slice. If the byte is not found -1 is returned.
     */
    public int indexOfByte(int b, int offset, int length)
    {
        checkArgument((b >> Byte.SIZE) == 0, "byte value out of range");
        return indexOfByte((byte) b, offset, length);
    }

    /**
     * Returns the index of the first occurrence of the byte within the specified
     * region of this slice. If the byte is not found -1 is returned.
     */
    public int indexOfByte(byte b, int offset, int length)
    {
        checkFromIndexSize(offset, length, size);
        return indexOfByteUnchecked(b, offset, offset + length);
    }

    private int indexOfByteUnchecked(byte b, int offset, int end)
    {
        int length = end - offset;
        if (length < SIZE_OF_LONG) {
            for (; offset < end; offset++) {
                if (getByteUnchecked(offset) == b) {
                    return offset;
                }
            }
            return -1;
        }

        long pattern = repeat(b);
        long matches = match(getLongUnchecked(offset), pattern);
        if (matches != 0) {
            return offset + (numberOfTrailingZeros(matches) >>> 3);
        }
        if (length <= VECTOR_SEARCH_THRESHOLD) {
            int lastStart = end - SIZE_OF_LONG;
            matches = match(getLongUnchecked(lastStart), pattern);
            return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
        }
        if (HAS_VECTOR_API) {
            int found = SliceVector.indexOfByte(base, baseOffset + offset, baseOffset + end, b);
            return found < 0 ? -1 : found - baseOffset;
        }
        return indexOfByteSwar(pattern, offset + SIZE_OF_LONG, end);
    }

    private int indexOfByteSwar(long pattern, int offset, int end)
    {
        int lastStart = end - SIZE_OF_LONG;
        for (; offset < lastStart; offset += SIZE_OF_LONG) {
            long matches = match(getLongUnchecked(offset), pattern);
            if (matches != 0) {
                return offset + (numberOfTrailingZeros(matches) >>> 3);
            }
        }
        long matches = match(getLongUnchecked(lastStart), pattern);
        return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
    }

    /**
     * Returns the index of the first occurrence of any of the given bytes at or after {@code offset},
     * or {@code -1} if none occurs in the remainder of this slice.
     * The returned index is absolute, not relative to {@code offset}.
     */
    public int indexOfAnyByte(byte first, byte second, int offset)
    {
        checkFromIndexSize(offset, 0, size);

        int length = size - offset;
        if (length < SIZE_OF_LONG) {
            for (; offset < size; offset++) {
                byte current = getByteUnchecked(offset);
                if (current == first || current == second) {
                    return offset;
                }
            }
            return -1;
        }

        long firstPattern = repeat(first);
        long secondPattern = repeat(second);
        long value = getLongUnchecked(offset);
        long matches = match(value, firstPattern) | match(value, secondPattern);
        if (matches != 0) {
            return offset + (numberOfTrailingZeros(matches) >>> 3);
        }
        if (length <= VECTOR_SEARCH_THRESHOLD) {
            int lastStart = size - SIZE_OF_LONG;
            value = getLongUnchecked(lastStart);
            matches = match(value, firstPattern) | match(value, secondPattern);
            return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
        }
        if (HAS_VECTOR_API) {
            int found = SliceVector.indexOfAnyByte(base, baseOffset + offset, baseOffset + size, first, second);
            return found < 0 ? -1 : found - baseOffset;
        }
        return indexOfAnyByteSwar(firstPattern, secondPattern, offset + SIZE_OF_LONG);
    }

    private int indexOfAnyByteSwar(long firstPattern, long secondPattern, int offset)
    {
        int lastStart = size - SIZE_OF_LONG;
        for (; offset < lastStart; offset += SIZE_OF_LONG) {
            long value = getLongUnchecked(offset);
            long matches = match(value, firstPattern) | match(value, secondPattern);
            if (matches != 0) {
                return offset + (numberOfTrailingZeros(matches) >>> 3);
            }
        }
        long value = getLongUnchecked(lastStart);
        long matches = match(value, firstPattern) | match(value, secondPattern);
        return matches != 0 ? lastStart + (numberOfTrailingZeros(matches) >>> 3) : -1;
    }

    /**
     * Returns the index of the first byte in this slice contained in {@code set},
     * or {@code -1} if none occurs.
     */
    public int indexOfAnyByte(ByteSet set)
    {
        requireNonNull(set, "set is null");
        int found = set.indexOfAnyUnchecked(base, baseOffset, baseOffset + size);
        return found < 0 ? -1 : found - baseOffset;
    }

    /**
     * Returns the absolute index of the first byte at or after {@code offset}
     * contained in {@code set}, or {@code -1} if none occurs in the remainder of this slice.
     *
     * @throws IndexOutOfBoundsException if {@code offset} is negative or greater than {@code length()}
     */
    public int indexOfAnyByte(ByteSet set, int offset)
    {
        requireNonNull(set, "set is null");
        checkFromIndexSize(offset, 0, size);
        int found = set.indexOfAnyUnchecked(base, baseOffset + offset, baseOffset + size);
        return found < 0 ? -1 : found - baseOffset;
    }

    /**
     * Returns the absolute index of the first byte within {@code [offset, offset + length)}
     * contained in {@code set}, or {@code -1} if none occurs in the specified region.
     *
     * @throws IndexOutOfBoundsException if {@code offset} or {@code length} is negative,
     * or {@code offset + length} is greater than {@code length()}
     */
    public int indexOfAnyByte(ByteSet set, int offset, int length)
    {
        requireNonNull(set, "set is null");
        checkFromIndexSize(offset, length, size);
        int start = baseOffset + offset;
        int found = set.indexOfAnyUnchecked(base, start, start + length);
        return found < 0 ? -1 : found - baseOffset;
    }

    /**
     * Returns the index of the first byte in this slice not contained in {@code set},
     * or {@code -1} if every byte in this slice is contained in {@code set}.
     */
    public int indexOfAnyByteExcept(ByteSet set)
    {
        requireNonNull(set, "set is null");
        int found = set.indexOfAnyExceptUnchecked(base, baseOffset, baseOffset + size);
        return found < 0 ? -1 : found - baseOffset;
    }

    /**
     * Returns the absolute index of the first byte at or after {@code offset}
     * not contained in {@code set}, or {@code -1} if every byte in the remainder of this slice
     * is contained in {@code set}.
     *
     * @throws IndexOutOfBoundsException if {@code offset} is negative or greater than {@code length()}
     */
    public int indexOfAnyByteExcept(ByteSet set, int offset)
    {
        requireNonNull(set, "set is null");
        checkFromIndexSize(offset, 0, size);
        int found = set.indexOfAnyExceptUnchecked(base, baseOffset + offset, baseOffset + size);
        return found < 0 ? -1 : found - baseOffset;
    }

    /**
     * Returns the absolute index of the first byte within {@code [offset, offset + length)}
     * not contained in {@code set}, or {@code -1} if every byte in the specified region
     * is contained in {@code set}.
     *
     * @throws IndexOutOfBoundsException if {@code offset} or {@code length} is negative,
     * or {@code offset + length} is greater than {@code length()}
     */
    public int indexOfAnyByteExcept(ByteSet set, int offset, int length)
    {
        requireNonNull(set, "set is null");
        checkFromIndexSize(offset, length, size);
        int start = baseOffset + offset;
        int found = set.indexOfAnyExceptUnchecked(base, start, start + length);
        return found < 0 ? -1 : found - baseOffset;
    }

    private static long repeat(byte b)
    {
        return (b & 0xFFL) * 0x01010101_01010101L;
    }

    /**
     * Sets the high bit of every byte of {@code value} equal to the byte broadcast in {@code pattern}.
     * Because of borrow propagation (Hacker's Delight 6-1), a byte equal to {@code pattern ^ 0x01}
     * immediately following a match can also have its high bit set; only the lowest flagged byte is
     * guaranteed to be a real match, so callers iterating past the first bit must re-verify byte 0.
     */
    private static long match(long value, long pattern)
    {
        long xor = value ^ pattern;
        return (xor - 0x01010101_01010101L) & ~xor & 0x80808080_80808080L;
    }

    /**
     * Returns the index of the first occurrence of the pattern within this slice.
     * If the pattern is not found -1 is returned. If the pattern is empty and this
     * slice is non-empty, zero is returned.
     */
    public int indexOf(Slice pattern)
    {
        return indexOf(pattern, 0);
    }

    /**
     * Returns the index of the first occurrence of the pattern within this slice.
     * If the pattern is not found -1 is returned. If the pattern is empty and
     * {@code offset} is non-negative and less than {@code length()}, {@code offset}
     * is returned.
     */
    public int indexOf(Slice pattern, int offset)
    {
        if (size == 0 || offset >= size || offset < 0) {
            return -1;
        }
        return indexOfUnchecked(pattern, offset, size);
    }

    /**
     * Returns the index of the first occurrence of the pattern within the specified
     * region of this slice. The returned index is absolute, not relative to {@code offset}.
     * If the pattern is not found or the region is empty, -1 is returned. If the pattern
     * is empty and the region is non-empty, {@code offset} is returned.
     *
     * @throws IndexOutOfBoundsException if {@code offset} or {@code length} is negative,
     * or {@code offset + length} is greater than {@code length()}
     */
    public int indexOf(Slice pattern, int offset, int length)
    {
        checkFromIndexSize(offset, length, size);
        if (length == 0) {
            return -1;
        }
        return indexOfUnchecked(pattern, offset, offset + length);
    }

    private int indexOfUnchecked(Slice pattern, int offset, int end)
    {
        int patternLength = pattern.length();
        if (patternLength == 0) {
            return offset;
        }

        if (patternLength == 1) {
            return indexOfByteUnchecked(pattern.getByteUnchecked(0), offset, end);
        }

        int lastValidIndex = end - patternLength;
        if (offset > lastValidIndex) {
            return -1;
        }

        int candidates = lastValidIndex - offset + 1;
        // Exact-length match (1 candidate): avoids indexOfSmall's endpoint byte loads and unaligned
        // interior compare (measured ~1.3x faster on Graviton4 for 16-byte equal-length inputs).
        if (candidates == 1) {
            return equalsUnchecked(offset, pattern.base, pattern.baseOffset, patternLength) ? offset : -1;
        }

        if (HAS_VECTOR_API && candidates >= VECTOR_SEARCH_THRESHOLD) {
            // Check the first few positions inline so short-token callers (such as split/split_part
            // on a multi-byte delimiter) avoid setting up a full vector block for nearby matches.
            int inlineEnd = offset + 4;
            int inlineMatch = indexOfSmall(pattern, offset, inlineEnd);
            if (inlineMatch >= 0) {
                return inlineMatch;
            }
            int vectorStart = lastValidIndex - inlineEnd + 1 >= VECTOR_SEARCH_THRESHOLD ? inlineEnd : offset;
            int found = SliceVector.indexOf(base, baseOffset + vectorStart, baseOffset + lastValidIndex + 1, pattern.base, pattern.baseOffset, patternLength);
            return found < 0 ? -1 : found - baseOffset;
        }

        if (candidates < SIZE_OF_LONG) {
            return indexOfSmall(pattern, offset, lastValidIndex + 1);
        }

        int found = indexOfSwar(base, baseOffset + offset, baseOffset + lastValidIndex + 1, pattern.base, pattern.baseOffset, patternLength);
        return found < 0 ? -1 : found - baseOffset;
    }

    private int indexOfSmall(Slice pattern, int start, int endExclusive)
    {
        int patternLength = pattern.length();
        byte first = pattern.getByteUnchecked(0);
        byte last = pattern.getByteUnchecked(patternLength - 1);
        int lastDelta = patternLength - 1;
        for (int i = start; i < endExclusive; i++) {
            if (getByteUnchecked(i) == first
                    && getByteUnchecked(i + lastDelta) == last
                    && (patternLength == 2 || equalsUnchecked(i + 1, pattern.base, pattern.baseOffset + 1, patternLength - 2))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * 64-bit SWAR pattern search over candidate start positions {@code [start, limit)},
     * returning the matching index into {@code haystack} or {@code -1}.
     * Caller guarantees {@code patternLength >= 2}, {@code limit - start >= SIZE_OF_LONG},
     * and that the full pattern fits starting at {@code limit - 1}.
     */
    private static int indexOfSwar(byte[] haystack, int start, int limit, byte[] needle, int needleOffset, int patternLength)
    {
        long firstPattern = repeat(needle[needleOffset]);
        long secondPattern = repeat(needle[needleOffset + 1]);
        int lastStart = limit - SIZE_OF_LONG;
        int pos = start;
        for (; pos < lastStart; pos += SIZE_OF_LONG) {
            long matches = match((long) LONG_HANDLE.get(haystack, pos), firstPattern);
            if (matches != 0) {
                matches &= match((long) LONG_HANDLE.get(haystack, pos + 1), secondPattern);
                if (matches != 0) {
                    int found = checkSwarCandidates(haystack, pos, needle, needleOffset, patternLength, matches);
                    if (found >= 0) {
                        return found;
                    }
                }
            }
        }

        long tailMatches = match((long) LONG_HANDLE.get(haystack, lastStart), firstPattern)
                & (-1L << ((pos - lastStart) << 3));
        if (tailMatches != 0) {
            tailMatches &= match((long) LONG_HANDLE.get(haystack, lastStart + 1), secondPattern);
            if (tailMatches != 0) {
                return checkSwarCandidates(haystack, lastStart, needle, needleOffset, patternLength, tailMatches);
            }
        }
        return -1;
    }

    private static int checkSwarCandidates(byte[] haystack, int pos, byte[] needle, int needleOffset, int patternLength, long matches)
    {
        if (patternLength == 2) {
            short expected = (short) SHORT_HANDLE.get(needle, needleOffset);
            while (matches != 0) {
                int candidate = pos + (numberOfTrailingZeros(matches) >>> 3);
                if ((short) SHORT_HANDLE.get(haystack, candidate) == expected) {
                    return candidate;
                }
                matches &= matches - 1;
            }
            return -1;
        }
        if (patternLength == 3) {
            byte first = needle[needleOffset];
            byte second = needle[needleOffset + 1];
            byte third = needle[needleOffset + 2];
            while (matches != 0) {
                int candidate = pos + (numberOfTrailingZeros(matches) >>> 3);
                // match() can also flag a byte equal to first ^ 0x01 right after a real match due to
                // borrow propagation, so re-verify byte 0 (the 2- and 4+-byte branches check it via short/int head).
                if (haystack[candidate + 2] == third && haystack[candidate + 1] == second && haystack[candidate] == first) {
                    return candidate;
                }
                matches &= matches - 1;
            }
            return -1;
        }

        int head = (int) INT_HANDLE.get(needle, needleOffset);
        while (matches != 0) {
            int candidate = pos + (numberOfTrailingZeros(matches) >>> 3);
            if ((int) INT_HANDLE.get(haystack, candidate) == head) {
                if (patternLength == SIZE_OF_INT
                        || Arrays.equals(haystack, candidate + SIZE_OF_INT, candidate + patternLength, needle, needleOffset + SIZE_OF_INT, needleOffset + patternLength)) {
                    return candidate;
                }
            }
            matches &= matches - 1;
        }
        return -1;
    }

    public int lastIndexOfByte(byte b, int fromIndex)
    {
        if (size == 0 || fromIndex < 0) {
            return -1;
        }
        if (fromIndex >= size) {
            fromIndex = size - 1;
        }
        int length = fromIndex + 1;
        if (length < SIZE_OF_LONG) {
            for (int offset = fromIndex; offset >= 0; offset--) {
                if (getByteUnchecked(offset) == b) {
                    return offset;
                }
            }
            return -1;
        }
        long pattern = repeat(b);
        int found = lastMatchInWord(length - SIZE_OF_LONG, b, pattern);
        if (found >= 0) {
            return found;
        }
        if (length <= VECTOR_SEARCH_THRESHOLD) {
            return length > SIZE_OF_LONG ? lastMatchInWord(0, b, pattern) : -1;
        }
        if (HAS_VECTOR_API) {
            int idx = SliceVector.lastIndexOfByte(base, baseOffset, baseOffset + length, b);
            return idx < 0 ? -1 : idx - baseOffset;
        }
        return lastIndexOfByteSwar(b, pattern, fromIndex - SIZE_OF_LONG);
    }

    private int lastIndexOfByteSwar(byte b, long pattern, int offset)
    {
        for (; offset >= SIZE_OF_LONG - 1; offset -= SIZE_OF_LONG) {
            int found = lastMatchInWord(offset - SIZE_OF_LONG + 1, b, pattern);
            if (found >= 0) {
                return found;
            }
        }
        return lastMatchInWord(0, b, pattern);
    }

    private int lastMatchInWord(int wordStart, byte b, long pattern)
    {
        long hasZero = match(getLongUnchecked(wordStart), pattern);
        while (hasZero != 0) {
            int byteIndex = 7 - (numberOfLeadingZeros(hasZero) >>> 3);
            int candidateIndex = wordStart + byteIndex;
            if (getByteUnchecked(candidateIndex) == b) {
                return candidateIndex;
            }
            hasZero &= ~(0x80L << (byteIndex * 8));
        }
        return -1;
    }

    /**
     * Returns the index of the last occurrence of the pattern within this slice.
     * If the pattern is not found -1 is returned. If pattern is empty, the
     * length of this slice is returned.
     */
    public int lastIndexOf(Slice slice)
    {
        return lastIndexOf(slice, size);
    }

    /**
     * Returns the index of the last occurrence of the pattern within this slice,
     * searching backward starting at the given offset.
     * If the pattern is not found -1 is returned. If pattern is empty, the
     * offset is returned.
     */
    public int lastIndexOf(Slice pattern, int offset)
    {
        if (size == 0 && pattern.size == 0) {
            return 0;
        }

        if (size == 0 || offset < 0) {
            return -1;
        }

        if (pattern.length() == 0) {
            return Math.min(offset, size);
        }

        // Clamp offset to the last valid position
        int lastValidIndex = size - pattern.length();
        int index = Math.min(offset, lastValidIndex);
        if (index < 0) {
            return -1;
        }

        byte firstByte = pattern.getByteUnchecked(0);
        while (index >= 0) {
            index = lastIndexOfByte(firstByte, index);
            if (index < 0) {
                break;
            }

            if (equalsUnchecked(index, pattern.byteArray(), pattern.byteArrayOffset(), pattern.length())) {
                return index;
            }

            index--;
        }

        return -1;
    }

    /**
     * Compares the content of the specified buffer to the content of this
     * buffer.  This comparison is performed byte by byte using an unsigned
     * comparison.
     */
    @SuppressWarnings("ObjectEquality")
    @Override
    public int compareTo(Slice that)
    {
        if (this == that) {
            return 0;
        }
        return compareTo(0, size, that, 0, that.size);
    }

    /**
     * Compares a portion of this slice with a portion of the specified slice.  Equality is
     * solely based on the contents of the slice.
     */
    @SuppressWarnings("ObjectEquality")
    public int compareTo(int offset, int length, Slice that, int otherOffset, int otherLength)
    {
        if ((this == that) && (offset == otherOffset) && (length == otherLength)) {
            return 0;
        }
        return Arrays.compareUnsigned(
                base,
                baseOffset + offset,
                baseOffset + offset + length,
                that.base,
                that.baseOffset + otherOffset,
                that.baseOffset + otherOffset + otherLength);
    }

    /**
     * Compares the specified object with this slice for equality.  Equality is
     * solely based on the contents of the slice.
     */
    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Slice that)) {
            return false;
        }

        if (length() != that.length()) {
            return false;
        }

        return equalsUnchecked(0, that.byteArray(), that.byteArrayOffset(), length());
    }

    /**
     * Returns the hash code of this slice.  The hash code is cached once calculated,
     * and any future changes to the slice will not affect the hash code.
     */
    @SuppressWarnings("NonFinalFieldReferencedInHashCode")
    @Override
    public int hashCode()
    {
        if (hash != 0) {
            return hash;
        }

        hash = hashCode(0, size);
        return hash;
    }

    /**
     * Returns the hash code of a portion of this slice.
     */
    public int hashCode(int offset, int length)
    {
        return (int) XxHash64.hash(this, offset, length);
    }

    /**
     * Compares a portion of this slice with a portion of the specified slice.  Equality is
     * solely based on the contents of the slice.
     */
    @SuppressWarnings("ObjectEquality")
    public boolean equals(int offset, int length, Slice that, int otherOffset, int otherLength)
    {
        if (length != otherLength) {
            return false;
        }

        if ((this == that) && (offset == otherOffset)) {
            return true;
        }
        return equalsUnchecked(offset, that.byteArray(), that.byteArrayOffset() + otherOffset, length);
    }

    public boolean equals(int offset, int length, byte[] that, int otherOffset, int otherLength)
    {
        if (length != otherLength) {
            return false;
        }
        return equalsUnchecked(offset, that, otherOffset, length);
    }

    boolean equalsUnchecked(int offset, byte[] that, int otherOffset, int length)
    {
        return Arrays.equals(
                base,
                baseOffset + offset,
                baseOffset + offset + length,
                that,
                otherOffset,
                otherOffset + length);
    }

    /**
     * Creates a slice input backed by this slice.  Any changes to this slice
     * will be immediately visible to the slice input.
     */
    public BasicSliceInput getInput()
    {
        return new BasicSliceInput(this);
    }

    /**
     * Creates a slice output backed by this slice.  Any data written to the
     * slice output will be immediately visible in this slice.
     */
    public SliceOutput getOutput()
    {
        return new BasicSliceOutput(this);
    }

    /**
     * Decodes the contents of this slice into a string with the specified
     * character set name.
     */
    public String toString(Charset charset)
    {
        return toString(0, length(), charset);
    }

    /**
     * Decodes the contents of this slice into a string using the UTF-8
     * character set.
     */
    public String toStringUtf8()
    {
        return toString(UTF_8);
    }

    /**
     * Decodes the contents of this slice into a string using the US_ASCII
     * character set.  The low-order 7 bits of each byte are converted directly
     * into a code point for the string.
     */
    public String toStringAscii()
    {
        return toStringAscii(0, size);
    }

    public String toStringAscii(int index, int length)
    {
        checkFromIndexSize(index, length, length());
        if (length == 0) {
            return "";
        }

        return new String(byteArray(), byteArrayOffset() + index, length, StandardCharsets.US_ASCII);
    }

    /**
     * Decodes the specified portion of this slice into a string with the specified
     * character set name.
     */
    public String toString(int index, int length, Charset charset)
    {
        if (length == 0) {
            return "";
        }
        return new String(byteArray(), byteArrayOffset() + index, length, charset);
    }

    public ByteBuffer toByteBuffer()
    {
        return toByteBuffer(0, size);
    }

    public ByteBuffer toByteBuffer(int index, int length)
    {
        checkFromIndexSize(index, length, length());

        if (length() == 0) {
            return EMPTY_BYTE_BUFFER;
        }

        return ByteBuffer.wrap(byteArray(), byteArrayOffset() + index, length).slice();
    }

    /**
     * Returns information about the slice offset, and length
     */
    @Override
    public String toString()
    {
        StringBuilder builder = new StringBuilder("Slice{");
        builder.append("base=").append(identityToString(base)).append(", ");
        builder.append("baseOffset=").append(baseOffset);
        builder.append(", length=").append(length());
        builder.append('}');
        return builder.toString();
    }

    private static String identityToString(Object o)
    {
        if (o == null) {
            return null;
        }
        return o.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(o));
    }
}
