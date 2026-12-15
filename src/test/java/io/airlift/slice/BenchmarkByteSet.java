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

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

@SuppressWarnings("MethodMayBeStatic")
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(value = 1, jvmArgsAppend = "--add-modules=jdk.incubator.vector")
@Warmup(iterations = 4, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
public class BenchmarkByteSet
{
    private static final ByteSet JSON_STOP = ByteSet.builder()
            .addRange(0x00, 0x1F)
            .add('"')
            .add('\\')
            .addRange(0x80, 0xFF)
            .build();

    private static final ByteSet SINGLE_QUOTE = ByteSet.of((byte) '"');
    private static final ByteSet CRLF = ByteSet.of((byte) '\r', (byte) '\n');
    private static final ByteSet CSV_DELIMS = ByteSet.builder().addAscii(",\"\r\n").build();
    private static final ByteSet ASCII_DIGITS = ByteSet.range('0', '9');
    private static final ByteSet URL_UNRESERVED = ByteSet.builder()
            .addRange('A', 'Z')
            .addRange('a', 'z')
            .addRange('0', '9')
            .addAscii("-._~")
            .build();
    private static final ByteSet UNIVERSAL_SET = buildUniversalSet();

    private static ByteSet buildUniversalSet()
    {
        ByteSet.Builder builder = ByteSet.builder();
        for (int i = 0; i < 16; i++) {
            if (i != 6) {
                builder.add((i << 4) | i);
                builder.add((i << 4) | ((i + 1) & 0xF));
                builder.add((i << 4) | ((i + 5) & 0xF));
            }
            else {
                builder.add(0x66);
                builder.add(0x67);
                builder.add(0x6B);
            }
        }
        return builder.build();
    }

    @Benchmark
    public int jsonStop_byteSet_slice(JsonStopData data)
    {
        return data.slice.indexOfAnyByte(JSON_STOP);
    }

    @Benchmark
    public int jsonStop_scalar(JsonStopData data)
    {
        return scalarJsonStop(data.bytes, data.offset, data.offset + data.size);
    }

    @Benchmark
    public int shortToken_byteSet_slice(ShortTokenData data)
    {
        return data.slice.indexOfAnyByte(JSON_STOP, data.startOffset);
    }

    @Benchmark
    public int shortToken_scalar(ShortTokenData data)
    {
        return scalarJsonStop(data.bytes, data.startOffset, data.bytes.length);
    }

    @Benchmark
    public int shape_single_byteSet(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByte(SINGLE_QUOTE);
    }

    @Benchmark
    public int shape_single_sliceIndexOfByte(ShapeData data)
    {
        return data.asciiSlice.indexOfByte((byte) '"');
    }

    @Benchmark
    public int shape_crlf_byteSet(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByte(CRLF);
    }

    @Benchmark
    public int shape_crlf_sliceIndexOfAny2(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByte((byte) '\r', (byte) '\n', 0);
    }

    @Benchmark
    public int shape_csv4_byteSet(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByte(CSV_DELIMS);
    }

    @Benchmark
    public int shape_digitsExcept_byteSet(ShapeData data)
    {
        return data.digitsSlice.indexOfAnyByteExcept(ASCII_DIGITS);
    }

    @Benchmark
    public int shape_urlUnreservedExcept_byteSet(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByteExcept(URL_UNRESERVED);
    }

    @Benchmark
    public int shape_universal256_byteSet(ShapeData data)
    {
        return data.asciiSlice.indexOfAnyByte(UNIVERSAL_SET);
    }

    @Benchmark
    public int dispatch_monomorphic(DispatchData data)
    {
        return data.slice.indexOfAnyByte(JSON_STOP, data.startOffset);
    }

    @Benchmark
    public int dispatch_megamorphic(DispatchData data)
    {
        ByteSet set = data.sets[data.counter++ & 3];
        return data.slice.indexOfAnyByte(set, data.startOffset);
    }

    private static int scalarJsonStop(byte[] bytes, int start, int end)
    {
        for (int i = start; i < end; i++) {
            byte b = bytes[i];
            if (b < 0x20 || b == '"' || b == '\\') {
                return i;
            }
        }
        return -1;
    }

    @State(Scope.Thread)
    public static class JsonStopData
    {
        @Param({"8", "16", "32", "64", "256", "1024", "16384", "65536"})
        private int size;

        @Param({"end", "miss"})
        private String match;

        private byte[] bytes;
        private int offset;
        private Slice slice;

        @Setup
        public void setup()
        {
            offset = 7;
            bytes = new byte[size + 16];
            Arrays.fill(bytes, (byte) 'a');
            if ("end".equals(match)) {
                bytes[offset + size - 1] = '"';
            }
            slice = Slices.wrappedBuffer(bytes, offset, size);
        }
    }

    @State(Scope.Thread)
    public static class ShortTokenData
    {
        @Param({"3", "6", "10", "20", "40", "128"})
        private int tokenLength;

        private byte[] bytes;
        private int startOffset;
        private Slice slice;

        @Setup
        public void setup()
        {
            bytes = new byte[65536];
            Arrays.fill(bytes, (byte) 'a');
            startOffset = 7;
            bytes[startOffset + tokenLength] = '"';
            slice = Slices.wrappedBuffer(bytes);
        }
    }

    @State(Scope.Thread)
    public static class ShapeData
    {
        @Param({"16", "64", "1024", "16384"})
        private int size;

        private Slice asciiSlice;
        private Slice digitsSlice;

        @Setup
        public void setup()
        {
            int offset = 7;
            byte[] asciiBytes = new byte[size + 16];
            Arrays.fill(asciiBytes, (byte) 'a');
            asciiSlice = Slices.wrappedBuffer(asciiBytes, offset, size);

            byte[] digitBytes = new byte[size + 16];
            Arrays.fill(digitBytes, (byte) '5');
            digitsSlice = Slices.wrappedBuffer(digitBytes, offset, size);
        }
    }

    @State(Scope.Thread)
    public static class DispatchData
    {
        @Param({"10", "64"})
        private int tokenLength;

        private int startOffset;
        private Slice slice;
        private ByteSet[] sets;
        private int counter;

        @Setup
        public void setup()
        {
            byte[] bytes = new byte[65536];
            Arrays.fill(bytes, (byte) 'a');
            startOffset = 7;
            bytes[startOffset + tokenLength] = '"';
            slice = Slices.wrappedBuffer(bytes);
            sets = new ByteSet[] {JSON_STOP, SINGLE_QUOTE, CSV_DELIMS, URL_UNRESERVED.complement()};
        }
    }

    static void main()
            throws RunnerException
    {
        Options options = new OptionsBuilder()
                .verbosity(VerboseMode.NORMAL)
                .include(".*" + BenchmarkByteSet.class.getSimpleName() + ".*")
                .build();
        new Runner(options).run();
    }
}
