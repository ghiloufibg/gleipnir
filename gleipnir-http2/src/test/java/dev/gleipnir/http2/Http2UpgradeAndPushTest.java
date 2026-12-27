package dev.gleipnir.http2;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.PushPromiseHandler;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The h2c upgrade and server push, on both transports, with the JDK client and with raw frames. */
class Http2UpgradeAndPushTest {

  private static final byte[] PREFACE =
      "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
  private static final InetSocketAddress ANY_PORT =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

  private Transport transport;

  static Stream<Arguments> transports() {
    return Stream.of(
        Arguments.of(Named.of("virtual-thread", (Supplier<Transport>) VirtualThreadTransport::new)),
        Arguments.of(Named.of("event-loop", (Supplier<Transport>) () -> new NioTransport(2))));
  }

  private static HttpHandler handler() {
    return Http2TestServer.handler();
  }

  private static PushPolicy stylesheetFor(final String page) {
    return (request, response) ->
        request.path().equals(page) ? List.of("/style.css", "/app.js") : List.of();
  }

  private Server start(final Supplier<Transport> factory, final PushPolicy policy) {
    transport = factory.get();
    return Http2Server.start(
        transport, ANY_PORT, TransportConfig.defaults(), HttpLimits.defaults(), handler(), policy);
  }

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private static int port(final Server server) {
    return ((InetSocketAddress) server.localAddress()).getPort();
  }

  // ---- h2c upgrade ----------------------------------------------------------------------------

  @ParameterizedTest
  @MethodSource("transports")
  void the_jdk_client_upgrades_a_cleartext_connection_to_http2(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, PushPolicy.none());
    final HttpClient client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_2)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    final HttpResponse<String> first =
        client.send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port(server) + "/page"))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    final HttpResponse<String> second =
        client.send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port(server) + "/again"))
                .build(),
            HttpResponse.BodyHandlers.ofString());

    assertThat(first.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(first.body()).isEqualTo("hello from HTTP/2.0 /page");
    assertThat(second.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(second.body()).isEqualTo("hello from HTTP/2.0 /again");
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_post_body_survives_the_upgrade(final Supplier<Transport> factory) throws Exception {
    final Server server = start(factory, PushPolicy.none());
    final HttpClient client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_2)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    final HttpResponse<String> response =
        client.send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port(server) + "/echo"))
                .POST(HttpRequest.BodyPublishers.ofString("payload"))
                .build(),
            HttpResponse.BodyHandlers.ofString());

    assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(response.body()).isEqualTo("payload");
  }

  private record Frame(int type, int flags, int streamId, byte[] payload) {}

  private static void writeFrame(
      final OutputStream out, final int type, final int flags, final int stream, final byte[] body)
      throws IOException {
    out.write(
        new byte[] {
          (byte) (body.length >>> 16),
          (byte) (body.length >>> 8),
          (byte) body.length,
          (byte) type,
          (byte) flags,
          (byte) (stream >>> 24),
          (byte) (stream >>> 16),
          (byte) (stream >>> 8),
          (byte) stream
        });
    out.write(body);
    out.flush();
  }

  private static Frame readFrame(final DataInputStream in) throws IOException {
    final byte[] header = new byte[9];
    in.readFully(header);
    final int length = ((header[0] & 0xFF) << 16) | ((header[1] & 0xFF) << 8) | (header[2] & 0xFF);
    final int stream =
        ((header[5] & 0x7F) << 24)
            | ((header[6] & 0xFF) << 16)
            | ((header[7] & 0xFF) << 8)
            | (header[8] & 0xFF);
    final byte[] payload = new byte[length];
    in.readFully(payload);
    return new Frame(header[3] & 0xFF, header[4] & 0xFF, stream, payload);
  }

  private static Socket rawClient(final Server server) throws IOException {
    final Socket socket = new Socket();
    socket.connect(server.localAddress(), 5000);
    socket.setSoTimeout(5000);
    return socket;
  }

  private static String readHttp1Head(final DataInputStream in) throws IOException {
    final ByteArrayOutputStream head = new ByteArrayOutputStream();
    while (!head.toString(StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n")) {
      head.write(in.readUnsignedByte());
    }
    return head.toString(StandardCharsets.ISO_8859_1);
  }

  private static String upgradeRequest(final String settingsHeader) {
    return "GET /raw HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade, HTTP2-Settings\r\n"
        + "Upgrade: h2c\r\n"
        + settingsHeader
        + "\r\n";
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_raw_upgrade_gets_101_then_the_response_on_stream_1(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, PushPolicy.none());
    try (Socket socket = rawClient(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      socket
          .getOutputStream()
          .write(
              upgradeRequest("HTTP2-Settings: AAMAAABk\r\n").getBytes(StandardCharsets.US_ASCII));

      final String head = readHttp1Head(in);
      assertThat(head).startsWith("HTTP/1.1 101");
      assertThat(head.toLowerCase()).contains("upgrade: h2c");

      socket.getOutputStream().write(PREFACE);
      writeFrame(socket.getOutputStream(), 0x4, 0, 0, new byte[0]);

      boolean sawSettings = false;
      byte[] headers = null;
      final ByteArrayOutputStream data = new ByteArrayOutputStream();
      boolean ended = false;
      while (!ended) {
        final Frame frame = readFrame(in);
        switch (frame.type()) {
          case 0x4 -> sawSettings |= (frame.flags() & 0x1) == 0;
          case 0x1 -> {
            assertThat(frame.streamId()).isEqualTo(1);
            headers = frame.payload();
          }
          case 0x0 -> {
            assertThat(frame.streamId()).isEqualTo(1);
            data.writeBytes(frame.payload());
            ended = (frame.flags() & 0x1) != 0;
          }
          default -> {}
        }
      }

      assertThat(sawSettings).isTrue();
      assertThat(headers[0] & 0xFF).as(":status 200").isEqualTo(0x88);
      assertThat(data.toString(StandardCharsets.US_ASCII)).isEqualTo("hello from HTTP/2.0 /raw");
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void an_upgrade_without_valid_settings_is_served_as_http1(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, PushPolicy.none());
    for (final String header :
        new String[] {"", "HTTP2-Settings: ***\r\n", "HTTP2-Settings: AAM\r\n"}) {
      try (Socket socket = rawClient(server)) {
        final DataInputStream in = new DataInputStream(socket.getInputStream());
        socket.getOutputStream().write(upgradeRequest(header).getBytes(StandardCharsets.US_ASCII));

        final String head = readHttp1Head(in);

        assertThat(head).as(header).startsWith("HTTP/1.1 200");
      }
    }
  }

  // ---- server push ----------------------------------------------------------------------------

  /** :method GET, :scheme http, :path /page, :authority localhost (literal, no Huffman). */
  private static byte[] getPageBlock() {
    final byte[] path = "/page".getBytes(StandardCharsets.US_ASCII);
    final byte[] host = "localhost".getBytes(StandardCharsets.US_ASCII);
    final ByteArrayOutputStream block = new ByteArrayOutputStream();
    block.write(0x82);
    block.write(0x86);
    block.write(0x44);
    block.write(path.length);
    block.writeBytes(path);
    block.write(0x41);
    block.write(host.length);
    block.writeBytes(host);
    return block.toByteArray();
  }

  private record Seen(List<Integer> promised, Map<Integer, String> bodies) {}

  private static Seen readUntilAllStreamsEnd(final DataInputStream in, final int streams)
      throws IOException {
    final List<Integer> promised = new ArrayList<>();
    final Map<Integer, ByteArrayOutputStream> data = new ConcurrentHashMap<>();
    int ended = 0;
    while (ended < streams) {
      final Frame frame = readFrame(in);
      if (frame.type() == 0x5) {
        assertThat(frame.streamId()).as("promised on the request stream").isEqualTo(1);
        promised.add(ByteBuffer.wrap(frame.payload()).getInt() & 0x7FFFFFFF);
      } else if (frame.type() == 0x0) {
        data.computeIfAbsent(frame.streamId(), k -> new ByteArrayOutputStream())
            .writeBytes(frame.payload());
        if ((frame.flags() & 0x1) != 0) {
          ended++;
        }
      } else if (frame.type() == 0x1 && (frame.flags() & 0x1) != 0) {
        ended++;
      }
    }
    final Map<Integer, String> bodies = new ConcurrentHashMap<>();
    data.forEach((id, bytes) -> bodies.put(id, bytes.toString(StandardCharsets.US_ASCII)));
    return new Seen(promised, bodies);
  }

  @ParameterizedTest
  @MethodSource("transports")
  void the_policy_pushes_resources_in_promised_streams(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, stylesheetFor("/page"));
    try (Socket socket = rawClient(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      socket.getOutputStream().write(PREFACE);
      writeFrame(socket.getOutputStream(), 0x4, 0, 0, new byte[0]);
      writeFrame(socket.getOutputStream(), 0x1, 0x5, 1, getPageBlock());

      final Seen seen = readUntilAllStreamsEnd(in, 3);

      assertThat(seen.promised()).containsExactly(2, 4);
      assertThat(seen.bodies().get(1)).isEqualTo("hello from HTTP/2.0 /page");
      assertThat(seen.bodies().get(2)).isEqualTo("hello from HTTP/2.0 /style.css");
      assertThat(seen.bodies().get(4)).isEqualTo("hello from HTTP/2.0 /app.js");
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void nothing_is_pushed_when_the_client_disabled_push(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, stylesheetFor("/page"));
    try (Socket socket = rawClient(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      socket.getOutputStream().write(PREFACE);
      // SETTINGS_ENABLE_PUSH = 0
      writeFrame(socket.getOutputStream(), 0x4, 0, 0, new byte[] {0, 2, 0, 0, 0, 0});
      writeFrame(socket.getOutputStream(), 0x1, 0x5, 1, getPageBlock());

      final Seen seen = readUntilAllStreamsEnd(in, 1);

      assertThat(seen.promised()).isEmpty();
      assertThat(seen.bodies().get(1)).isEqualTo("hello from HTTP/2.0 /page");
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_pushed_stream_can_be_cancelled_without_ending_the_connection(
      final Supplier<Transport> factory) throws Exception {
    final Server server = start(factory, stylesheetFor("/page"));
    try (Socket socket = rawClient(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      socket.getOutputStream().write(PREFACE);
      writeFrame(socket.getOutputStream(), 0x4, 0, 0, new byte[0]);
      writeFrame(socket.getOutputStream(), 0x1, 0x5, 1, getPageBlock());
      readUntilAllStreamsEnd(in, 3);

      // CANCEL on a pushed stream that has already finished is not an error
      writeFrame(socket.getOutputStream(), 0x3, 0, 2, new byte[] {0, 0, 0, 8});
      writeFrame(socket.getOutputStream(), 0x6, 0, 0, new byte[8]);

      Frame frame;
      do {
        frame = readFrame(in);
      } while (frame.type() != 0x6 && frame.type() != 0x7);
      assertThat(frame.type()).as("PING reply, not GOAWAY").isEqualTo(0x6);
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void the_jdk_client_receives_pushed_responses(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, stylesheetFor("/page"));
    final HttpClient client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_2)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    final ConcurrentMap<HttpRequest, CompletableFuture<HttpResponse<String>>> pushed =
        new ConcurrentHashMap<>();

    final HttpResponse<String> response =
        client
            .sendAsync(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port(server) + "/page"))
                    .build(),
                HttpResponse.BodyHandlers.ofString(),
                PushPromiseHandler.of(promise -> HttpResponse.BodyHandlers.ofString(), pushed))
            .get(10, TimeUnit.SECONDS);

    assertThat(response.body()).isEqualTo("hello from HTTP/2.0 /page");
    assertThat(pushed).hasSize(2);
    final List<String> bodies = new ArrayList<>();
    for (final CompletableFuture<HttpResponse<String>> future : pushed.values()) {
      bodies.add(future.get(10, TimeUnit.SECONDS).body());
    }
    assertThat(bodies)
        .containsExactlyInAnyOrder("hello from HTTP/2.0 /style.css", "hello from HTTP/2.0 /app.js");
  }

  @ParameterizedTest
  @MethodSource("transports")
  void requests_that_are_not_get_trigger_no_push(final Supplier<Transport> factory)
      throws Exception {
    final Server server = start(factory, (request, response) -> List.of("/style.css"));
    final HttpClient client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_2)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    final ConcurrentMap<HttpRequest, CompletableFuture<HttpResponse<String>>> pushed =
        new ConcurrentHashMap<>();

    final HttpResponse<String> response =
        client
            .sendAsync(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port(server) + "/echo"))
                    .POST(HttpRequest.BodyPublishers.ofString("x"))
                    .build(),
                HttpResponse.BodyHandlers.ofString(),
                PushPromiseHandler.of(promise -> HttpResponse.BodyHandlers.ofString(), pushed))
            .get(10, TimeUnit.SECONDS);

    assertThat(response.body()).isEqualTo("x");
    assertThat(pushed).isEmpty();
  }
}
