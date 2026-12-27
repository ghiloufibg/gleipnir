package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static dev.gleipnir.examples.Fixtures.readExactly;
import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.echo.EchoServer;
import dev.gleipnir.transport.nio.NioTransport;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ManyConnectionsTest {

  private static final int CONNECTIONS = 2000;

  @Test
  void two_event_loop_threads_serve_thousands_of_open_connections() throws IOException {
    final int threadsBefore = Thread.activeCount();
    try (NioTransport transport = new NioTransport(2)) {
      final Server server = EchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
      final List<Socket> clients = new ArrayList<>();
      try {
        for (int i = 0; i < CONNECTIONS; i++) {
          clients.add(rawClient(server.localAddress()));
        }
        await(Duration.ofSeconds(20), () -> server.activeConnections() == CONNECTIONS);

        for (int i = 0; i < CONNECTIONS; i += 100) {
          final Socket client = clients.get(i);
          client.getOutputStream().write(new byte[] {(byte) i});
          assertThat(readExactly(client, 1)).containsExactly((byte) i);
        }

        assertThat(Thread.activeCount() - threadsBefore).isLessThan(20);
      } finally {
        for (final Socket client : clients) {
          client.close();
        }
      }
      await(Duration.ofSeconds(20), () -> server.activeConnections() == 0);
    }
  }
}
