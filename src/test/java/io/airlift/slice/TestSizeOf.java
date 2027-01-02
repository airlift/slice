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

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.ToLongFunction;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSizeOf
{
    @Test
    public void testInstanceSize()
    {
        // instanceSize returns positive values
        assertThat(instanceSize(BasicClass.class)).isGreaterThan(0);
        assertThat(instanceSize(BasicRecord.class)).isGreaterThan(0);

        // Class and record with same fields should have the same instance size
        assertThat(instanceSize(BasicRecord.class)).isEqualTo(instanceSize(BasicClass.class));

        // Empty class should only have header size (aligned to 8 bytes)
        // With standard headers: 12 or 16 bytes, aligned to 16
        // With compact headers: 8 bytes
        assertThat(instanceSize(EmptyClass.class)).isIn(8, 16);

        // Class with single byte field should be header + 1, aligned to 8 bytes
        // With 12-byte header: 13 -> 16
        // With 16-byte header: 17 -> 24
        // With 8-byte compact header: 9 -> 16
        assertThat(instanceSize(SingleByteClass.class)).isIn(16, 24);

        // Adding a long field increases size by 8 bytes
        assertThat(instanceSize(ClassWithLong.class))
                .isEqualTo(instanceSize(EmptyClass.class) + 8);
    }

    @Test
    public void testArraySizes()
    {
        // Array sizes should be positive
        assertThat(sizeOfByteArray(0)).isGreaterThan(0);
        assertThat(sizeOfByteArray(100)).isGreaterThan(sizeOfByteArray(0));

        // Use larger arrays to avoid alignment effects absorbing the difference
        // Int array should grow by 4 bytes per element (test 8 elements = 32 bytes difference)
        assertThat(sizeOfIntArray(108) - sizeOfIntArray(100)).isEqualTo(8 * Integer.BYTES);

        // Long array should grow by 8 bytes per element (test 8 elements = 64 bytes difference)
        assertThat(sizeOfLongArray(108) - sizeOfLongArray(100)).isEqualTo(8 * Long.BYTES);

        // Object array element size depends on compressed oops (4 or 8 bytes per element)
        // Test 8 elements difference
        long elementSizeTotal = sizeOfObjectArray(108) - sizeOfObjectArray(100);
        assertThat(elementSizeTotal).isIn(8 * 4L, 8 * 8L);
    }

    @Test
    public void testOptionalSize()
    {
        List<String> measured = new ArrayList<>();
        ToLongFunction<String> valueSize = value -> {
            measured.add(value);
            return 42;
        };

        assertThat(sizeOf(null, valueSize)).isZero();
        assertThat(sizeOf(Optional.empty(), valueSize)).isZero();
        assertThat(measured).isEmpty();

        assertThat(sizeOf(Optional.of("value"), valueSize)).isEqualTo(instanceSize(Optional.class) + 42L);
        assertThat(measured).containsExactly("value");
    }

    @Test
    public void testPrimitiveOptionalSizes()
    {
        assertThat(sizeOf((OptionalInt) null)).isZero();
        assertThat(sizeOf(OptionalInt.empty())).isZero();
        assertThat(sizeOf(OptionalInt.of(0))).isEqualTo(instanceSize(OptionalInt.class));

        assertThat(sizeOf((OptionalLong) null)).isZero();
        assertThat(sizeOf(OptionalLong.empty())).isZero();
        assertThat(sizeOf(OptionalLong.of(0))).isEqualTo(instanceSize(OptionalLong.class));

        assertThat(sizeOf((OptionalDouble) null)).isZero();
        assertThat(sizeOf(OptionalDouble.empty())).isZero();
        assertThat(sizeOf(OptionalDouble.of(0))).isEqualTo(instanceSize(OptionalDouble.class));
    }

    @SuppressWarnings("unused")
    private static class EmptyClass {}

    @SuppressWarnings("unused")
    private static class SingleByteClass
    {
        private byte b;
    }

    @SuppressWarnings("unused")
    private static class ClassWithLong
    {
        private long l;
    }

    @SuppressWarnings("unused")
    private static class BasicClass
    {
        private String a;
        private int b;
        private long c;
        private boolean d;
    }

    @SuppressWarnings("unused")
    private record BasicRecord(String a, int b, long c, boolean d) {}
}
