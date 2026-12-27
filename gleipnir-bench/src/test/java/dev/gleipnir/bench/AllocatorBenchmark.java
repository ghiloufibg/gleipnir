package dev.gleipnir.bench;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.BufferAllocator;
import dev.gleipnir.core.buffer.PooledBufferAllocator;
import java.util.concurrent.TimeUnit;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/** Cost of getting a buffer, filling it and giving it back: heap versus pooled off-heap. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
public class AllocatorBenchmark {

  @Param({"256", "4096", "65536"})
  public int size;

  @Param({"heap", "pooled"})
  public String allocatorKind;

  private BufferAllocator allocator;
  private PooledBufferAllocator pooled;
  private byte[] payload;

  @Setup
  public void setUp() {
    payload = new byte[size];
    if (allocatorKind.equals("pooled")) {
      pooled = new PooledBufferAllocator(false, 256);
      allocator = pooled;
    } else {
      allocator = BufferAllocator.HEAP;
    }
  }

  @TearDown
  public void tearDown() {
    if (pooled != null) {
      pooled.close();
    }
  }

  @Benchmark
  public void allocateFillRelease(final Blackhole blackhole) {
    final Buffer buffer = allocator.buffer(size);
    buffer.writeBytes(payload);
    blackhole.consume(buffer.readableBytes());
    buffer.release();
  }
}
