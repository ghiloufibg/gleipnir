package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.closedByPeer;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static dev.gleipnir.examples.Fixtures.readExactly;
import static dev.gleipnir.examples.Fixtures.readLine;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.chat.ChatServer;
import dev.gleipnir.examples.echo.EchoServer;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Idle timeouts, connection limits and graceful shutdown behave the same on every transport. */
class LifecycleTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void silent_connections_are_closed_after_the_read_idle_timeout(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final TransportConfig config =
        TransportConfig.builder().readIdleTimeout(Duration.ofMillis(300)).build();
    final Server server = EchoServer.start(transport, ANY_PORT, config);

    try (Socket silent = rawClient(server.localAddress())) {
      final long start = System.nanoTime();

      assertThat(closedByPeer(silent, Duration.ofSeconds(5))).isTrue();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(250));
    }
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void connections_with_traffic_survive_the_idle_timeout(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final TransportConfig config =
        TransportConfig.builder().readIdleTimeout(Duration.ofMillis(500)).build();
    final Server server = EchoServer.start(transport, ANY_PORT, config);

    try (Socket busy = rawClient(server.localAddress())) {
      for (int i = 0; i < 12; i++) {
        busy.getOutputStream().write(new byte[] {(byte) i});
        assertThat(readExactly(busy, 1)).containsExactly((byte) i);
        Thread.sleep(100);
      }

      assertThat(server.activeConnections()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void connections_beyond_the_limit_are_rejected_until_one_leaves(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server =
        EchoServer.start(transport, ANY_PORT, TransportConfig.builder().maxConnections(2).build());
    final Socket first = rawClient(server.localAddress());
    final Socket second = rawClient(server.localAddress());
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 2);

    try (Socket third = rawClient(server.localAddress())) {
      assertThat(closedByPeer(third, Duration.ofSeconds(5))).isTrue();
    }
    assertThat(server.rejectedConnections()).isEqualTo(1);

    first.close();
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 1);
    try (Socket fourth = rawClient(server.localAddress())) {
      fourth.getOutputStream().write(new byte[] {5});
      assertThat(readExactly(fourth, 1)).containsExactly(5);
    }
    second.close();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void graceful_shutdown_lets_handlers_finish_and_returns_early(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server = ChatServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final Socket client = rawClient(server.localAddress());
    readLine(client);

    final long start = System.nanoTime();
    server.shutdown(Duration.ofSeconds(10));

    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    assertThat(readLine(client)).isEqualTo("* server shutting down");
    assertThat(closedByPeer(client, Duration.ofSeconds(5))).isTrue();
    assertThat(server.activeConnections()).isZero();
    assertThatThrownBy(() -> rawClient(server.localAddress())).isInstanceOf(IOException.class);
    client.close();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void shutdown_force_closes_connections_that_ignore_the_drain_deadline(
      final Supplier<Transport> factory) throws IOException {
    transport = factory.get();
    final Server server = EchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final Socket stubborn = rawClient(server.localAddress());
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 1);

    final long start = System.nanoTime();
    server.shutdown(Duration.ofMillis(500));
    final Duration took = Duration.ofNanos(System.nanoTime() - start);

    assertThat(took).isBetween(Duration.ofMillis(400), Duration.ofSeconds(5));
    assertThat(closedByPeer(stubborn, Duration.ofSeconds(5))).isTrue();
    assertThat(server.activeConnections()).isZero();
    stubborn.close();
  }
}
