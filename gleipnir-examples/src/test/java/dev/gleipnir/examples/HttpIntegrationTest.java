package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.closedByPeer;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.http.HttpFileServer;
import dev.gleipnir.http.HttpClient;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The HTTP server over real sockets, on both transports, against raw bytes and JDK clients. */
class HttpIntegrationTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private static final HttpHandler ECHO_HANDLER =
      request ->
          switch (request.path()) {
            case "/boom" -> throw new IllegalStateException("handler failure");
            case "/inject" ->
                HttpResponse.text(200, "x").withHeader("X-Evil", "a\r\nSet-Cookie: stolen=1");
            case "/close" -> HttpResponse.text(200, "bye").withHeader("Connection", "close");
            default ->
                new HttpResponse(
                    200,
                    dev.gleipnir.http.HttpHeaders.of("X-Method", request.method()),
                    request.body().length > 0
                        ? request.body()
                        : request.target().getBytes(StandardCharsets.UTF_8));
          };

  private Server start(
      final Supplier<Transport> factory, final TransportConfig config, final HttpHandler handler) {
    transport = factory.get();
    return dev.gleipnir.http.HttpServer.start(transport, ANY_PORT, config, handler);
  }

  /** Reads one response head and body (by Content-Length) from a raw socket. */
  private static String readResponse(final Socket socket) throws IOException {
    final InputStream in = socket.getInputStream();
    final ByteArrayOutputStream head = new ByteArrayOutputStream();
    while (!head.toString(StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n")) {
      final int b = in.read();
      if (b < 0) {
        return head.toString(StandardCharsets.ISO_8859_1);
      }
      head.write(b);
    }
    final String text = head.toString(StandardCharsets.ISO_8859_1);
    final java.util.regex.Matcher length =
        java.util.regex.Pattern.compile("(?i)content-length: (\\d+)").matcher(text);
    final int body =
        length.find() && !text.startsWith("HTTP/1.1 304") ? Integer.parseInt(length.group(1)) : 0;
    final boolean isHead = false;
    return text + (isHead ? "" : new String(in.readNBytes(body), StandardCharsets.ISO_8859_1));
  }

  private static void send(final Socket socket, final String text) throws IOException {
    socket.getOutputStream().write(text.getBytes(StandardCharsets.ISO_8859_1));
    socket.getOutputStream().flush();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void keep_alive_serves_several_requests_on_one_connection(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      for (int i = 0; i < 3; i++) {
        send(socket, "GET /n" + i + " HTTP/1.1\r\nHost: x\r\n\r\n");
        final String response = readResponse(socket);
        assertThat(response).startsWith("HTTP/1.1 200 OK\r\n").endsWith("/n" + i);
      }
      assertThat(server.activeConnections()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void pipelined_requests_are_answered_in_order(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(
          socket,
          "GET /one HTTP/1.1\r\nHost: x\r\n\r\n"
              + "POST /two HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nbody"
              + "GET /three HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");

      assertThat(readResponse(socket)).endsWith("/one");
      assertThat(readResponse(socket)).endsWith("body");
      assertThat(readResponse(socket)).endsWith("/three").contains("Connection: close");
      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void chunked_request_bodies_trickled_in_are_reassembled(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      final String request =
          "POST /c HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
              + "5\r\nhello\r\n7;name=value\r\n, world\r\n0\r\nX-Trailer: 1\r\n\r\n";
      for (final byte b : request.getBytes(StandardCharsets.ISO_8859_1)) {
        socket.getOutputStream().write(b);
        socket.getOutputStream().flush();
      }

      assertThat(readResponse(socket)).endsWith("hello, world");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void head_responses_carry_the_length_but_no_body(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "HEAD /head HTTP/1.1\r\nHost: x\r\n\r\n");
      final byte[] head = new byte[8192];
      final int read = socket.getInputStream().read(head);
      final String text = new String(head, 0, read, StandardCharsets.ISO_8859_1);

      assertThat(text)
          .startsWith("HTTP/1.1 200 OK")
          .contains("Content-Length: 5")
          .endsWith("\r\n\r\n");
      send(socket, "GET /after HTTP/1.1\r\nHost: x\r\n\r\n");
      assertThat(readResponse(socket)).endsWith("/after");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void http_1_0_and_connection_close_end_the_connection(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "GET /old HTTP/1.0\r\n\r\n");
      assertThat(readResponse(socket)).contains("Connection: close").endsWith("/old");
      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "GET /close HTTP/1.1\r\nHost: x\r\n\r\n");
      assertThat(readResponse(socket)).endsWith("bye");
      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void expect_continue_gets_an_interim_response_before_the_body(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(
          socket,
          "POST /e HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n");
      assertThat(readResponse(socket)).isEqualTo("HTTP/1.1 100 Continue\r\n\r\n");
      send(socket, "abc");
      assertThat(readResponse(socket)).startsWith("HTTP/1.1 200").endsWith("abc");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void malformed_requests_get_an_error_status_and_the_connection_is_closed(
      final Supplier<Transport> factory) throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);
    final String[][] cases = {
      {"GET /\r\n\r\n", "400"},
      {"GET / HTTP/1.1\r\n\r\n", "400"},
      {"GET / HTTP/1.1\nHost: x\n\n", "400"},
      {"GET / HTTP/1.1\r\nHost: x\r\nX : y\r\n\r\n", "400"},
      {
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
        "400"
      },
      {"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n", "501"},
      {"GET / HTTP/3.0\r\nHost: x\r\n\r\n", "505"},
      {"GET /" + "a".repeat(10_000) + " HTTP/1.1\r\nHost: x\r\n\r\n", "414"},
      {"GET / HTTP/1.1\r\nHost: x\r\nX: " + "b".repeat(20_000) + "\r\n\r\n", "431"},
      {"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 999999999\r\n\r\n", "413"},
    };

    for (final String[] testCase : cases) {
      try (Socket socket = rawClient(server.localAddress())) {
        send(socket, testCase[0]);
        assertThat(readResponse(socket)).startsWith("HTTP/1.1 " + testCase[1]);
        assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
      }
    }
    try (Socket healthy = rawClient(server.localAddress())) {
      send(healthy, "GET /ok HTTP/1.1\r\nHost: x\r\n\r\n");
      assertThat(readResponse(healthy)).endsWith("/ok");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void handler_failures_become_500_and_do_not_kill_the_connection(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "GET /boom HTTP/1.1\r\nHost: x\r\n\r\n");
      assertThat(readResponse(socket)).startsWith("HTTP/1.1 500");
      send(socket, "GET /fine HTTP/1.1\r\nHost: x\r\n\r\n");
      assertThat(readResponse(socket)).startsWith("HTTP/1.1 200").endsWith("/fine");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_response_header_cannot_split_the_response(final Supplier<Transport> factory)
      throws IOException {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "GET /inject HTTP/1.1\r\nHost: x\r\n\r\n");
      final String response = readResponse(socket);

      assertThat(response).startsWith("HTTP/1.1 500").doesNotContain("Set-Cookie");
      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_slow_partial_request_is_dropped_by_the_read_idle_timeout(final Supplier<Transport> factory)
      throws IOException {
    final Server server =
        start(
            factory,
            TransportConfig.builder().readIdleTimeout(Duration.ofMillis(400)).build(),
            ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      send(socket, "GET / HTTP/1.1\r\nHost: sl");

      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_jdk_http_client_works_against_the_server(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);
    final String base = "http://" + hostPort(server);
    final byte[] large = new byte[2_000_000];
    new Random(5).nextBytes(large);

    try (java.net.http.HttpClient client = java.net.http.HttpClient.newHttpClient()) {
      final var get =
          client.send(
              java.net.http.HttpRequest.newBuilder(URI.create(base + "/hello?x=1")).build(),
              BodyHandlers.ofString());
      assertThat(get.statusCode()).isEqualTo(200);
      assertThat(get.body()).isEqualTo("/hello?x=1");

      final var post =
          client.send(
              java.net.http.HttpRequest.newBuilder(URI.create(base + "/p"))
                  .POST(BodyPublishers.ofByteArray(large))
                  .build(),
              BodyHandlers.ofByteArray());
      assertThat(post.body()).isEqualTo(large);

      final var streamed =
          client.send(
              java.net.http.HttpRequest.newBuilder(URI.create(base + "/s"))
                  .POST(BodyPublishers.ofInputStream(() -> new java.io.ByteArrayInputStream(large)))
                  .build(),
              BodyHandlers.ofByteArray());
      assertThat(streamed.body()).isEqualTo(large);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_gleipnir_client_reuses_its_connection_and_notices_close(
      final Supplier<Transport> factory) {
    final Server server = start(factory, TransportConfig.defaults(), ECHO_HANDLER);

    try (HttpClient client =
        HttpClient.connect(transport, server.localAddress(), TransportConfig.defaults())) {
      assertThat(client.get("/a").bodyAsString()).isEqualTo("/a");
      assertThat(client.post("/b", "payload".getBytes(StandardCharsets.UTF_8)).bodyAsString())
          .isEqualTo("payload");
      assertThat(server.activeConnections()).isEqualTo(1);

      final HttpResponse closing = client.get("/close");
      assertThat(closing.bodyAsString()).isEqualTo("bye");
      assertThatThrownBy(() -> client.get("/again")).isInstanceOf(GleipnirChannelException.class);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_gleipnir_client_talks_to_a_jdk_http_server_including_chunked_responses(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final HttpServer jdk =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    jdk.createContext(
        "/echo",
        exchange -> {
          final byte[] body = exchange.getRequestBody().readAllBytes();
          exchange.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
          if (body.length > 0) {
            exchange.getResponseBody().write(body);
          }
          exchange.close();
        });
    jdk.createContext(
        "/chunked",
        exchange -> {
          exchange.sendResponseHeaders(200, 0);
          try (OutputStream out = exchange.getResponseBody()) {
            for (int i = 0; i < 5; i++) {
              out.write(("part" + i + ";").getBytes(StandardCharsets.UTF_8));
              out.flush();
            }
          }
        });
    jdk.start();
    try (HttpClient client =
        HttpClient.connect(transport, jdk.getAddress(), TransportConfig.defaults())) {
      assertThat(client.post("/echo", "ping".getBytes(StandardCharsets.UTF_8)).bodyAsString())
          .isEqualTo("ping");
      final HttpResponse chunked = client.get("/chunked");
      assertThat(chunked.bodyAsString()).isEqualTo("part0;part1;part2;part3;part4;");
      assertThat(chunked.headers().hasToken("Transfer-Encoding", "chunked")).isTrue();
    } finally {
      jdk.stop(0);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_file_server_serves_files_and_refuses_to_leave_its_root(
      final Supplier<Transport> factory, @TempDir final Path temp) throws Exception {
    final Path root = Files.createDirectories(temp.resolve("www"));
    Files.writeString(root.resolve("index.html"), "<h1>home</h1>");
    Files.writeString(root.resolve("data.json"), "{\"a\":1}");
    Files.createDirectories(root.resolve("docs"));
    Files.writeString(root.resolve("docs").resolve("index.html"), "docs index");
    Files.writeString(temp.resolve("secret.txt"), "top secret");
    transport = factory.get();
    final Server server =
        HttpFileServer.start(transport, ANY_PORT, TransportConfig.defaults(), root);

    try (HttpClient client =
        HttpClient.connect(transport, server.localAddress(), TransportConfig.defaults())) {
      final HttpResponse index = client.get("/");
      assertThat(index.bodyAsString()).isEqualTo("<h1>home</h1>");
      assertThat(index.headers().get("Content-Type")).startsWith("text/html");
      assertThat(client.get("/data.json").headers().get("Content-Type"))
          .isEqualTo("application/json");
      assertThat(client.get("/docs/").bodyAsString()).isEqualTo("docs index");
      assertThat(client.get("/missing.txt").status()).isEqualTo(404);
      assertThat(client.send(HttpRequest.post("/data.json", new byte[0])).status()).isEqualTo(405);
      for (final String attack :
          new String[] {
            "/../secret.txt",
            "/%2e%2e/secret.txt",
            "/docs/../../secret.txt",
            "/..%2fsecret.txt",
            "/%2e%2e%5csecret.txt",
            "/docs/%00",
          }) {
        final HttpResponse response = client.get(attack);
        assertThat(response.status()).as(attack).isIn(400, 403, 404);
        assertThat(response.bodyAsString()).as(attack).doesNotContain("top secret");
      }
      assertThat(client.get("/").status()).isEqualTo(200);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void bodies_over_the_configured_limit_are_refused(final Supplier<Transport> factory)
      throws IOException {
    transport = factory.get();
    final Server server =
        dev.gleipnir.http.HttpServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            HttpLimits.defaults().withMaxBodyBytes(100),
            ECHO_HANDLER);

    try (Socket socket = rawClient(server.localAddress())) {
      final byte[] body = new byte[200];
      Arrays.fill(body, (byte) 'z');
      send(socket, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 200\r\n\r\n");
      assertThat(readResponse(socket)).startsWith("HTTP/1.1 413");
    }
  }

  private static String hostPort(final Server server) {
    final InetSocketAddress address = (InetSocketAddress) server.localAddress();
    return address.getAddress().getHostAddress() + ":" + address.getPort();
  }
}
