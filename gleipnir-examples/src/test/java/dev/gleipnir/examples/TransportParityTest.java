package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.closedByPeer;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static dev.gleipnir.examples.Fixtures.readExactly;
import static dev.gleipnir.examples.Fixtures.readLine;
import static dev.gleipnir.examples.Fixtures.writeLine;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.chat.ChatServer;
import dev.gleipnir.examples.echo.EchoServer;
import dev.gleipnir.examples.kv.KeyValueClient;
import dev.gleipnir.examples.kv.KeyValueServer;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Every example server must behave identically on every transport. */
class TransportParityTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private Server echo(final Supplier<Transport> factory) {
    transport = factory.get();
    return EchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void echo_returns_small_and_large_payloads(final Supplier<Transport> factory) throws IOException {
    final Server server = echo(factory);
    final byte[] large = new byte[600_000];
    new Random(1).nextBytes(large);

    try (Socket client = rawClient(server.localAddress())) {
      client.getOutputStream().write(new byte[] {42});
      assertThat(readExactly(client, 1)).containsExactly(42);

      final Thread writer =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      client.getOutputStream().write(large);
                    } catch (final IOException e) {
                      throw new IllegalStateException(e);
                    }
                  });
      assertThat(readExactly(client, large.length)).isEqualTo(large);
      join(writer);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void echo_serves_many_clients_concurrently(final Supplier<Transport> factory) throws Exception {
    final Server server = echo(factory);
    final int clients = 50;
    final Thread[] threads = new Thread[clients];
    final boolean[] ok = new boolean[clients];
    for (int i = 0; i < clients; i++) {
      final int id = i;
      threads[i] =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket client = rawClient(server.localAddress())) {
                      final byte[] data = new byte[1000 + id];
                      Arrays.fill(data, (byte) id);
                      client.getOutputStream().write(data);
                      ok[id] = Arrays.equals(readExactly(client, data.length), data);
                    } catch (final IOException e) {
                      ok[id] = false;
                    }
                  });
    }
    for (final Thread thread : threads) {
      join(thread);
    }

    assertThat(ok).containsOnly(true);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void half_closed_client_still_receives_the_echo_then_eof(final Supplier<Transport> factory)
      throws IOException {
    final Server server = echo(factory);

    try (Socket client = rawClient(server.localAddress())) {
      client.getOutputStream().write("bye".getBytes(StandardCharsets.UTF_8));
      client.shutdownOutput();

      assertThat(new String(readExactly(client, 3), StandardCharsets.UTF_8)).isEqualTo("bye");
      assertThat(closedByPeer(client, Duration.ofSeconds(5))).isTrue();
    }
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void client_disconnecting_mid_stream_does_not_hurt_the_server(final Supplier<Transport> factory)
      throws IOException {
    final Server server = echo(factory);
    final Socket abrupt = rawClient(server.localAddress());
    abrupt.getOutputStream().write(new byte[100_000]);
    abrupt.setSoLinger(true, 0);
    abrupt.close();

    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
    try (Socket other = rawClient(server.localAddress())) {
      other.getOutputStream().write(new byte[] {7});
      assertThat(readExactly(other, 1)).containsExactly(7);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void chat_broadcasts_renames_and_announces_departures(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server = ChatServer.start(transport, ANY_PORT, TransportConfig.defaults());

    try (Socket alice = rawClient(server.localAddress())) {
      assertThat(readLine(alice)).startsWith("Welcome, you are user-");
      try (Socket bob = rawClient(server.localAddress())) {
        assertThat(readLine(bob)).startsWith("Welcome, you are user-");
        assertThat(readLine(alice)).endsWith(" joined").startsWith("* user-");

        writeLine(alice, "/nick alice");
        assertThat(readLine(alice)).isEqualTo("You are now alice");
        assertThat(readLine(bob)).endsWith(" is now alice");

        writeLine(alice, "hello\r");
        assertThat(readLine(bob)).isEqualTo("alice: hello");

        writeLine(bob, "/quit");
        assertThat(readLine(alice)).endsWith(" left");
        assertThat(closedByPeer(bob, Duration.ofSeconds(5))).isTrue();
      }
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void chat_drops_a_client_that_sends_an_endless_line(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server = ChatServer.start(transport, ANY_PORT, TransportConfig.defaults());

    try (Socket client = rawClient(server.localAddress())) {
      readLine(client);
      client.getOutputStream().write(new byte[5000]);

      assertThat(closedByPeer(client, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void key_value_round_trips_over_a_gleipnir_client(final Supplier<Transport> factory) {
    transport = factory.get();
    final Server server = KeyValueServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final byte[] big = new byte[400_000];
    new Random(2).nextBytes(big);

    try (KeyValueClient client =
        KeyValueClient.connect(transport, server.localAddress(), TransportConfig.defaults())) {
      assertThat(client.get("missing")).isEmpty();
      client.put("a", "one".getBytes(StandardCharsets.UTF_8));
      client.put("big", big);

      assertThat(client.get("a")).hasValue("one".getBytes(StandardCharsets.UTF_8));
      assertThat(client.get("big")).hasValue(big);
      assertThat(client.delete("a")).isTrue();
      assertThat(client.delete("a")).isFalse();
      assertThat(client.get("a")).isEmpty();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void key_value_rejects_oversized_and_malformed_frames(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server = KeyValueServer.start(transport, ANY_PORT, TransportConfig.defaults());

    try (Socket oversized = rawClient(server.localAddress())) {
      oversized.getOutputStream().write(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F});
      assertThat(closedByPeer(oversized, Duration.ofSeconds(5))).isTrue();
    }
    try (Socket malformed = rawClient(server.localAddress())) {
      malformed.getOutputStream().write(new byte[] {2, 99, 0});
      final byte[] reply = readExactly(malformed, 2);
      assertThat(reply[1]).isEqualTo((byte) 3);
      assertThat(closedByPeer(malformed, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void writing_to_a_closed_channel_fails(final Supplier<Transport> factory) {
    transport = factory.get();
    final Server server = KeyValueServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final KeyValueClient client =
        KeyValueClient.connect(transport, server.localAddress(), TransportConfig.defaults());

    client.close();
    await(Duration.ofSeconds(5), () -> !client.channel().isActive());

    assertThatThrownBy(() -> client.get("x")).isInstanceOf(GleipnirChannelException.class);
    assertThat(client.channel().closeFuture()).isCompleted();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void connecting_to_a_closed_port_fails(final Supplier<Transport> factory) throws IOException {
    transport = factory.get();
    final java.net.SocketAddress dead;
    try (java.net.ServerSocket probe = new java.net.ServerSocket(0)) {
      dead = probe.getLocalSocketAddress();
    }

    assertThatThrownBy(
            () ->
                KeyValueClient.connect(
                    transport,
                    dead,
                    TransportConfig.builder().connectTimeout(Duration.ofSeconds(2)).build()))
        .isInstanceOf(GleipnirChannelException.class);
  }

  private static void join(final Thread thread) {
    try {
      thread.join(30_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("interrupted", e);
    }
  }
}
