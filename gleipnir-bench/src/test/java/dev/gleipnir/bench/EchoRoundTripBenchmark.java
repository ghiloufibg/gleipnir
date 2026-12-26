package dev.gleipnir.bench;

import dev.gleipnir.core.buffer.BufferAllocator;
import dev.gleipnir.core.buffer.PooledBufferAllocator;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.echo.EchoServer;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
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

/**
 * One request and its echo over loopback on a persistent connection, for each combination of
 * transport and buffer allocator.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 4, time = 2)
@Fork(1)
@State(Scope.Thread)
public class EchoRoundTripBenchmark {

  @Param({"virtual-thread", "event-loop"})
  public String transportKind;

  @Param({"heap", "pooled"})
  public String allocatorKind;

  @Param({"64", "8192"})
  public int payloadSize;

  private Transport transport;
  private PooledBufferAllocator pooled;
  private Socket client;
  private OutputStream out;
  private DataInputStream in;
  private byte[] request;
  private byte[] response;

  @Setup
  public void setUp() throws IOException {
    transport =
        transportKind.equals("event-loop") ? new NioTransport(2) : new VirtualThreadTransport();
    BufferAllocator allocator = BufferAllocator.HEAP;
    if (allocatorKind.equals("pooled")) {
      pooled = new PooledBufferAllocator(false, 256);
      allocator = pooled;
    }
    final Server server =
        EchoServer.start(
            transport,
            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
            TransportConfig.builder().allocator(allocator).build());
    client = new Socket();
    client.connect(server.localAddress());
    client.setTcpNoDelay(true);
    out = client.getOutputStream();
    in = new DataInputStream(client.getInputStream());
    request = new byte[payloadSize];
    response = new byte[payloadSize];
  }

  @TearDown
  public void tearDown() throws IOException {
    client.close();
    transport.close();
    if (pooled != null) {
      pooled.close();
    }
  }

  @Benchmark
  public byte[] roundTrip() throws IOException {
    out.write(request);
    in.readFully(response);
    return response;
  }
}
