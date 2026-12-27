package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.closedByPeer;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static dev.gleipnir.examples.Fixtures.readExactly;
import static dev.gleipnir.examples.Fixtures.readLine;
import static dev.gleipnir.examples.Fixtures.writeLine;
import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.buffer.PooledBufferAllocator;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.chat.ChatServer;
import dev.gleipnir.examples.echo.EchoServer;
import dev.gleipnir.examples.kv.KeyValueClient;
import dev.gleipnir.examples.kv.KeyValueServer;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** With pooled buffers, every buffer must come back to the pool whatever the connections do. */
class PooledBuffersLeakTest {

  private static void assertNoBuffersLeft(final PooledBufferAllocator allocator) {
    await(Duration.ofSeconds(10), () -> allocator.outstandingBuffers() == 0);
    System.gc();
    assertThat(allocator.outstandingBuffers()).isZero();
    assertThat(allocator.leakedBuffers()).isZero();
    assertThat(allocator.totalAllocations()).isPositive();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void echo_under_load_returns_every_buffer(final Supplier<Transport> factory) throws Exception {
    try (PooledBufferAllocator allocator = new PooledBufferAllocator();
        Transport transport = factory.get()) {
      final TransportConfig config = TransportConfig.builder().allocator(allocator).build();
      final Server server = EchoServer.start(transport, ANY_PORT, config);

      final Thread[] clients = new Thread[20];
      for (int i = 0; i < clients.length; i++) {
        final int seed = i;
        clients[i] =
            Thread.ofVirtual()
                .start(
                    () -> {
                      try (Socket client = rawClient(server.localAddress())) {
                        final Random random = new Random(seed);
                        for (int round = 0; round < 50; round++) {
                          final byte[] data = new byte[1 + random.nextInt(20_000)];
                          random.nextBytes(data);
                          client.getOutputStream().write(data);
                          assertThat(readExactly(client, data.length)).isEqualTo(data);
                        }
                      } catch (final IOException e) {
                        throw new IllegalStateException(e);
                      }
                    });
      }
      for (final Thread client : clients) {
        client.join(60_000);
      }
      await(Duration.ofSeconds(10), () -> server.activeConnections() == 0);

      assertNoBuffersLeft(allocator);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void key_value_and_chat_return_every_buffer_including_failure_paths(
      final Supplier<Transport> factory) throws Exception {
    try (PooledBufferAllocator allocator = new PooledBufferAllocator();
        Transport transport = factory.get()) {
      final TransportConfig config = TransportConfig.builder().allocator(allocator).build();
      final Server kv = KeyValueServer.start(transport, ANY_PORT, config);
      final Server chat = ChatServer.start(transport, ANY_PORT, config);

      try (KeyValueClient client = KeyValueClient.connect(transport, kv.localAddress(), config)) {
        for (int i = 0; i < 200; i++) {
          client.put("key-" + i, new byte[i * 10]);
          assertThat(client.get("key-" + i)).isPresent();
        }
      }
      try (Socket oversized = rawClient(kv.localAddress())) {
        oversized.getOutputStream().write(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F});
        assertThat(closedByPeer(oversized, Duration.ofSeconds(5))).isTrue();
      }
      try (Socket abrupt = rawClient(kv.localAddress())) {
        abrupt.getOutputStream().write(new byte[] {50, 1, 2, 3});
      }
      try (Socket alice = rawClient(chat.localAddress())) {
        readLine(alice);
        final Socket bob = rawClient(chat.localAddress());
        readLine(bob);
        readLine(alice);
        writeLine(alice, "hi");
        assertThat(readLine(bob)).endsWith("hi");
        alice.getOutputStream().write(new byte[3000]);
        assertThat(closedByPeer(alice, Duration.ofSeconds(5))).isTrue();
        bob.close();
      }
      kv.shutdown(Duration.ofSeconds(2));
      chat.shutdown(Duration.ofSeconds(2));

      assertNoBuffersLeft(allocator);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_client_that_never_reads_does_not_leak_queued_buffers(final Supplier<Transport> factory)
      throws Exception {
    try (PooledBufferAllocator allocator = new PooledBufferAllocator();
        Transport transport = factory.get()) {
      final TransportConfig config = TransportConfig.builder().allocator(allocator).build();
      final Server server = EchoServer.start(transport, ANY_PORT, config);

      final Socket stuck = rawClient(server.localAddress());
      stuck.setSoLinger(true, 0);
      final Thread writer =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      for (int i = 0; i < 400; i++) {
                        stuck.getOutputStream().write(new byte[16 * 1024]);
                      }
                    } catch (final IOException expected) {
                      // the connection is reset below while the server still has data queued
                    }
                  });
      Thread.sleep(500);
      stuck.close();
      writer.join(10_000);
      server.shutdown(Duration.ofSeconds(1));

      assertNoBuffersLeft(allocator);
    }
  }
}
