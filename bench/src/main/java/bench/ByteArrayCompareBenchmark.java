package bench;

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

import java.util.Random;
import java.util.concurrent.TimeUnit;

/** One pair of arrays per run: the same length and difference every call. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class ByteArrayCompareBenchmark {

    @Param({"1", "8", "16", "17", "32", "100", "1000"})
    public int length;

    // FIRST: differ in byte 0, LAST: differ in the last byte, NONE: equal contents
    @Param({"FIRST", "LAST", "NONE"})
    public String diff;

    private byte[] a;
    private byte[] b;

    @Setup
    public void setup() {
        a = new byte[length];
        new Random(42).nextBytes(a);
        // a separate array, so no implementation can short-circuit on identity
        b = a.clone();
        if ("FIRST".equals(diff)) {
            b[0] ^= (byte) 0x80;
        } else if ("LAST".equals(diff)) {
            b[length - 1] ^= (byte) 0x80;
        }
    }

    @Benchmark
    public int loop() {
        return Impls.loop(a, b);
    }

    @Benchmark
    public int compareUnsigned() {
        return Impls.compareUnsigned(a, b);
    }

    @Benchmark
    public int sortUtil() {
        return Impls.sortUtil(a, b);
    }

    @Benchmark
    public boolean equals() {
        return Impls.equals(a, b);
    }

    @Benchmark
    public int hybrid() {
        return Impls.hybrid(a, b);
    }
}
