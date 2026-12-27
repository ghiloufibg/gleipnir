package dev.gleipnir.tls;

import static dev.gleipnir.tls.TlsFixtures.ANY_PORT;
import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpClient;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpResponse;
import dev.gleipnir.http.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;
import javax.net.ssl.HttpsURLConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The HTTP server behind TLS, on both transports. */
class HttpsTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private Server httpsServer(final Supplier<Transport> factory) {
    transport = factory.get();
    return Tls.bind(
        transport,
        TlsFixtures.serverContext("TLSv1.3"),
        ANY_PORT,
        TransportConfig.defaults(),
        HttpServer.initializer(
            HttpLimits.defaults(),
            request ->
                HttpResponse.text(200, "secure " + request.method() + " " + request.path())));
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void the_jdk_https_client_gets_a_response(final Supplier<Transport> factory) throws Exception {
    final Server server = httpsServer(factory);
    final InetSocketAddress address = (InetSocketAddress) server.localAddress();

    final HttpsURLConnection connection =
        (HttpsURLConnection)
            URI.create("https://127.0.0.1:" + address.getPort() + "/page").toURL().openConnection();
    connection.setSSLSocketFactory(TlsFixtures.clientContext("TLSv1.3").getSocketFactory());
    try {
      assertThat(connection.getResponseCode()).isEqualTo(200);
      assertThat(new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8))
          .isEqualTo("secure GET /page");
    } finally {
      connection.disconnect();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void the_gleipnir_client_reuses_one_tls_connection(final Supplier<Transport> factory) {
    final Server server = httpsServer(factory);

    try (HttpClient client =
        HttpClient.connect(
            init ->
                Tls.connect(
                    transport,
                    TlsFixtures.clientContext("TLSv1.3"),
                    server.localAddress(),
                    TransportConfig.defaults(),
                    init),
            "localhost")) {
      for (int i = 0; i < 5; i++) {
        assertThat(client.get("/n" + i).bodyAsString()).isEqualTo("secure GET /n" + i);
      }
      assertThat(client.post("/post", new byte[100_000]).status()).isEqualTo(200);
      assertThat(server.activeConnections()).isEqualTo(1);
    }
  }
}
