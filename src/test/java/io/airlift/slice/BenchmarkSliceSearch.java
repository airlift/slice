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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

@SuppressWarnings("MethodMayBeStatic")
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(value = 1, jvmArgsAppend = "--add-modules=jdk.incubator.vector")
@Warmup(iterations = 4, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
public class BenchmarkSliceSearch
{
    @Benchmark
    public int indexOfByte(ByteSearchData data)
    {
        return data.slice.indexOfByte(data.target);
    }

    @Benchmark
    public int indexOfAnyByte(ByteSearchData data)
    {
        return data.slice.indexOfAnyByte(data.otherTarget, data.target, 0);
    }

    @Benchmark
    public int lastIndexOfByte(LastByteSearchData data)
    {
        return data.slice.lastIndexOfByte(data.target, data.slice.length() - 1);
    }

    @Benchmark
    public int indexOfPattern(PatternSearchData data)
    {
        return data.haystack.indexOf(data.pattern);
    }

    @Benchmark
    public int indexOfCommonEndpoints(CommonEndpointPatternData data)
    {
        return data.haystack.indexOf(data.pattern);
    }

    @Benchmark
    public int tokenizeMultiByteDelimiter(TokenizeData data)
    {
        Slice input = data.input;
        Slice delimiter = data.delimiter;
        int tokens = 0;
        int pos = 0;
        int delimiterLength = delimiter.length();
        while (pos < input.length()) {
            int next = input.indexOf(delimiter, pos);
            tokens++;
            if (next < 0) {
                break;
            }
            pos = next + delimiterLength;
        }
        return tokens;
    }

    @State(Scope.Thread)
    public static class ByteSearchData
    {
        @Param({"4", "16", "32", "48", "64", "128", "1024", "10000"})
        private int size;

        @Param({"early", "after8", "end", "miss"})
        private String match;

        private Slice slice;
        private byte target = (byte) 'Z';
        private byte otherTarget = (byte) 'Y';

        @Setup
        public void setup()
        {
            byte[] bytes = new byte[size + 16];
            Arrays.fill(bytes, (byte) 'a');
            int offset = 7;
            if ("early".equals(match)) {
                bytes[offset + Math.min(2, size - 1)] = target;
            }
            else if ("after8".equals(match)) {
                bytes[offset + Math.min(10, size - 1)] = target;
            }
            else if ("end".equals(match)) {
                bytes[offset + size - 1] = target;
            }
            slice = Slices.wrappedBuffer(bytes, offset, size);
        }
    }

    @State(Scope.Thread)
    public static class LastByteSearchData
    {
        @Param({"4", "16", "32", "48", "64", "128", "1024", "10000"})
        private int size;

        @Param({"early", "after8", "start", "miss"})
        private String match;

        private Slice slice;
        private byte target = (byte) 'Z';

        @Setup
        public void setup()
        {
            byte[] bytes = new byte[size + 16];
            Arrays.fill(bytes, (byte) 'a');
            int offset = 7;
            if ("early".equals(match)) {
                bytes[offset + Math.max(0, size - 3)] = target;
            }
            else if ("after8".equals(match)) {
                bytes[offset + Math.max(0, size - 11)] = target;
            }
            else if ("start".equals(match)) {
                bytes[offset] = target;
            }
            slice = Slices.wrappedBuffer(bytes, offset, size);
        }
    }

    @State(Scope.Thread)
    public static class PatternSearchData
    {
        @Param({"16", "48", "64", "1024", "10000"})
        private int size;

        @Param({"1", "2", "4", "8", "16"})
        private int patternLength;

        @Param({"end", "miss"})
        private String match;

        private Slice haystack;
        private Slice pattern;

        @Setup
        public void setup()
        {
            byte[] bytes = new byte[size + 16];
            for (int i = 0; i < bytes.length; i++) {
                bytes[i] = (byte) ('a' + (i % 13));
            }
            int offset = 7;
            byte[] pat = new byte[patternLength];
            pat[0] = (byte) 'X';
            for (int i = 1; i < patternLength - 1; i++) {
                pat[i] = (byte) ('0' + (i % 10));
            }
            if (patternLength > 1) {
                pat[patternLength - 1] = (byte) 'Z';
            }
            if ("end".equals(match) && size >= patternLength) {
                System.arraycopy(pat, 0, bytes, offset + size - patternLength, patternLength);
            }
            haystack = Slices.wrappedBuffer(bytes, offset, size);
            pattern = Slices.wrappedBuffer(pat);
        }
    }

    @State(Scope.Thread)
    public static class CommonEndpointPatternData
    {
        @Param({"64", "1024"})
        private int size;

        @Param({"4", "8"})
        private int patternLength;

        private Slice haystack;
        private Slice pattern;

        @Setup
        public void setup()
        {
            byte[] bytes = new byte[size + 16];
            // First and last bytes of the pattern ('a') are common across the haystack
            Arrays.fill(bytes, (byte) 'a');
            int offset = 7;
            byte[] pat = new byte[patternLength];
            Arrays.fill(pat, (byte) 'b');
            pat[0] = (byte) 'a';
            pat[patternLength - 1] = (byte) 'a';
            System.arraycopy(pat, 0, bytes, offset + size - patternLength, patternLength);
            haystack = Slices.wrappedBuffer(bytes, offset, size);
            pattern = Slices.wrappedBuffer(pat);
        }
    }

    @State(Scope.Thread)
    public static class TokenizeData
    {
        @Param({"4", "16", "64"})
        private int tokenLength;

        private Slice input;
        private Slice delimiter;

        @Setup
        public void setup()
        {
            String token = "x".repeat(tokenLength);
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < 128; i++) {
                if (i > 0) {
                    builder.append(", ");
                }
                builder.append(token);
            }
            input = Slices.wrappedBuffer(builder.toString().getBytes(StandardCharsets.UTF_8));
            delimiter = Slices.wrappedBuffer(", ".getBytes(StandardCharsets.UTF_8));
        }
    }

    static void main()
            throws RunnerException
    {
        Options options = new OptionsBuilder()
                .verbosity(VerboseMode.NORMAL)
                .include(".*" + BenchmarkSliceSearch.class.getSimpleName() + ".*")
                .build();

        new Runner(options).run();
    }
}
