package dev.gleipnir.examples;

import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.transport.linux.EpollTransport;
import dev.gleipnir.transport.linux.IoUringTransport;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.params.provider.Arguments;

/** Shared helpers: the list of transports every parity test runs on, and raw socket utilities. */
public final class Fixtures {

  public static final InetSocketAddress ANY_PORT =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

  private Fixtures() {}

  /** Every transport under test; each parity test runs once per entry. */
  public static Stream<Arguments> transports() {
    final Stream.Builder<Arguments> all = Stream.builder();
    all.add(transport("virtual-thread", VirtualThreadTransport::new));
    all.add(transport("event-loop", () -> new NioTransport(2)));
    if (EpollTransport.isAvailable()) {
      all.add(transport("epoll", () -> new EpollTransport(2)));
    }
    if (IoUringTransport.isAvailable()) {
      all.add(transport("io-uring", () -> new IoUringTransport(2)));
    }
    return all.build();
  }

  private static Arguments transport(final String name, final Supplier<Transport> factory) {
    return Arguments.of(named(name, factory));
  }

  private static Object named(final String name, final Supplier<Transport> factory) {
    return org.junit.jupiter.api.Named.of(name, factory);
  }

  public static Socket rawClient(final java.net.SocketAddress address) throws IOException {
    final Socket socket = new Socket();
    socket.connect(address, 5000);
    socket.setSoTimeout(5000);
    return socket;
  }

  public static String readLine(final Socket socket) throws IOException {
    final InputStream in = socket.getInputStream();
    final StringBuilder line = new StringBuilder();
    int b;
    while ((b = in.read()) != -1 && b != '\n') {
      line.append((char) b);
    }
    if (b == -1 && line.isEmpty()) {
      return null;
    }
    return line.toString();
  }

  public static void writeLine(final Socket socket, final String text) throws IOException {
    socket.getOutputStream().write((text + "\n").getBytes(StandardCharsets.UTF_8));
    socket.getOutputStream().flush();
  }

  public static byte[] readExactly(final Socket socket, final int length) throws IOException {
    final byte[] bytes = new byte[length];
    int read = 0;
    while (read < length) {
      final int n = socket.getInputStream().read(bytes, read, length - read);
      if (n < 0) {
        throw new IOException("stream ended after " + read + " of " + length + " bytes");
      }
      read += n;
    }
    return bytes;
  }

  /** True if the peer closed the connection (EOF or reset) within the timeout; drains any data. */
  public static boolean closedByPeer(final Socket socket, final Duration timeout) {
    try {
      socket.setSoTimeout((int) timeout.toMillis());
      while (socket.getInputStream().read() != -1) {
        // drain until the peer closes
      }
      return true;
    } catch (final SocketTimeoutException e) {
      return false;
    } catch (final IOException e) {
      return true;
    }
  }

  public static void await(final Duration timeout, final BooleanSupplier condition) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("condition not met within " + timeout);
      }
      try {
        Thread.sleep(10);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted", e);
      }
    }
  }
}
