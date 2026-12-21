package bench;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.openjdk.jmh.annotations.*;

import java.util.concurrent.TimeUnit;

/** MemorySegment.compare on two segments, regions at unaligned offsets like rows in a page. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(2)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class MemorySegmentCompareBenchmark {

    private static final int OFFSET1 = 3;
    private static final int OFFSET2 = 17;

    @Param({"4", "8", "12", "16", "20", "24", "32", "48", "64", "100", "1000"})
    public int length;

    @Param({"FIRST", "MIDDLE", "LAST"})
    public String diff;

    @Param({"heap"})
    public String memory;

    private MemorySegment seg1;
    private MemorySegment seg2;

    @Setup
    public void setup() {
        final int size = 4096;
        if ("heap".equals(memory)) {
            seg1 = MemorySegmentFactory.wrap(new byte[size]);
            seg2 = MemorySegmentFactory.wrap(new byte[size]);
        } else {
            seg1 = MemorySegmentFactory.allocateOffHeapUnsafeMemory(size);
            seg2 = MemorySegmentFactory.allocateOffHeapUnsafeMemory(size);
        }
        for (int i = 0; i < length; i++) {
            final byte b = (byte) ('a' + i % 26);
            seg1.put(OFFSET1 + i, b);
            seg2.put(OFFSET2 + i, b);
        }
        if (!"NONE".equals(diff)) {
            final int pos =
                    "FIRST".equals(diff) ? 0 : "MIDDLE".equals(diff) ? length / 2 : length - 1;
            seg2.put(OFFSET2 + pos, (byte) (seg1.get(OFFSET1 + pos) + 1));
        }
    }

    @Benchmark
    public int compare() {
        return seg1.compare(seg2, OFFSET1, OFFSET2, length);
    }
}
