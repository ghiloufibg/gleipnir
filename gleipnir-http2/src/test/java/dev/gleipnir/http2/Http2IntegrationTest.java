package dev.gleipnir.http2;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.tls.Tls;
import dev.gleipnir.tls.TlsOptions;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** HTTP/2 on both transports: the JDK client over TLS with ALPN, and raw frames in cleartext. */
class Http2IntegrationTest {

  private static final byte[] PREFACE =
      "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

  private static final InetSocketAddress ANY_PORT =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

  private Transport transport;

  static Stream<Arguments> transports() {
    return Stream.of(
        Arguments.of(
            org.junit.jupiter.api.Named.of(
                "virtual-thread", (Supplier<Transport>) VirtualThreadTransport::new)),
        Arguments.of(
            org.junit.jupiter.api.Named.of(
                "event-loop", (Supplier<Transport>) () -> new NioTransport(2))));
  }

  private static HttpHandler handler() {
    return Http2TestServer.handler();
  }

  private static Socket rawClient(final java.net.SocketAddress address) throws IOException {
    final Socket socket = new Socket();
    socket.connect(address, 5000);
    socket.setSoTimeout(5000);
    return socket;
  }

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private static SSLContext sslContext() throws Exception {
    final char[] password = "changeit".toCharArray();
    final KeyStore keystore = KeyStore.getInstance("PKCS12");
    try (InputStream in = Http2IntegrationTest.class.getResourceAsStream("/test-keystore.p12")) {
      keystore.load(in, password);
    }
    final KeyManagerFactory keys =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keys.init(keystore, password);
    final TrustManagerFactory trust =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(keystore);
    final SSLContext context = SSLContext.getInstance("TLSv1.3");
    context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);
    return context;
  }

  private Server tlsServer(final Supplier<Transport> factory, final SSLContext context) {
    transport = factory.get();
    return Tls.bind(
        transport,
        context,
        TlsOptions.defaults().withApplicationProtocols("h2", "http/1.1"),
        ANY_PORT,
        TransportConfig.defaults(),
        Http2Server.initializer(HttpLimits.defaults().withMaxBodyBytes(8L << 20), handler()));
  }

  private static HttpClient client(final SSLContext context, final HttpClient.Version version) {
    return HttpClient.newBuilder()
        .sslContext(context)
        .version(version)
        .connectTimeout(Duration.ofSeconds(5))
        .build();
  }

  private static URI uri(final Server server, final String path) {
    return URI.create(
        "https://localhost:" + ((InetSocketAddress) server.localAddress()).getPort() + path);
  }

  @ParameterizedTest
  @MethodSource("transports")
  void the_jdk_client_negotiates_h2_and_gets_a_response(final Supplier<Transport> factory)
      throws Exception {
    final SSLContext context = sslContext();
    final Server server = tlsServer(factory, context);

    final HttpResponse<String> response =
        client(context, HttpClient.Version.HTTP_2)
            .send(
                HttpRequest.newBuilder(uri(server, "/page")).build(),
                HttpResponse.BodyHandlers.ofString());

    assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).isEqualTo("hello from HTTP/2.0 /page");
  }

  @ParameterizedTest
  @MethodSource("transports")
  void bodies_larger_than_the_flow_control_window_are_echoed(final Supplier<Transport> factory)
      throws Exception {
    final SSLContext context = sslContext();
    final Server server = tlsServer(factory, context);
    final byte[] body = new byte[700_000];
    new Random(5).nextBytes(body);

    final HttpResponse<byte[]> response =
        client(context, HttpClient.Version.HTTP_2)
            .send(
                HttpRequest.newBuilder(uri(server, "/echo"))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofByteArray());

    assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(response.body()).isEqualTo(body);
  }

  @ParameterizedTest
  @MethodSource("transports")
  void many_streams_share_one_connection(final Supplier<Transport> factory) throws Exception {
    final SSLContext context = sslContext();
    final Server server = tlsServer(factory, context);
    final HttpClient client = client(context, HttpClient.Version.HTTP_2);
    // The JDK client opens several connections for a burst that arrives before it knows the server
    // speaks h2, so establish the connection first.
    client.send(
        HttpRequest.newBuilder(uri(server, "/warmup")).build(),
        HttpResponse.BodyHandlers.ofString());

    final List<java.util.concurrent.CompletableFuture<HttpResponse<String>>> pending =
        new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      pending.add(
          client.sendAsync(
              HttpRequest.newBuilder(uri(server, "/n" + i)).build(),
              HttpResponse.BodyHandlers.ofString()));
    }

    for (int i = 0; i < pending.size(); i++) {
      assertThat(pending.get(i).get().body()).isEqualTo("hello from HTTP/2.0 /n" + i);
    }
    assertThat(server.activeConnections()).isEqualTo(1);
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_slow_stream_does_not_block_the_others_on_the_same_connection(
      final Supplier<Transport> factory) throws Exception {
    final SSLContext context = sslContext();
    final Server server = tlsServer(factory, context);
    final HttpClient client = client(context, HttpClient.Version.HTTP_2);
    client.send(
        HttpRequest.newBuilder(uri(server, "/warmup")).build(),
        HttpResponse.BodyHandlers.ofString());

    final long start = System.nanoTime();
    final var slow =
        client.sendAsync(
            HttpRequest.newBuilder(uri(server, "/slow")).build(),
            HttpResponse.BodyHandlers.ofString());
    final var fast =
        client.sendAsync(
            HttpRequest.newBuilder(uri(server, "/fast")).build(),
            HttpResponse.BodyHandlers.ofString());

    assertThat(fast.get(10, java.util.concurrent.TimeUnit.SECONDS).body())
        .isEqualTo("hello from HTTP/2.0 /fast");
    final long fastMillis = (System.nanoTime() - start) / 1_000_000;
    assertThat(slow.isDone()).as("slow response must still be pending").isFalse();
    assertThat(fastMillis).isLessThan(1500);
    assertThat(slow.get(10, java.util.concurrent.TimeUnit.SECONDS).body())
        .isEqualTo("hello from HTTP/2.0 /slow");
  }

  @ParameterizedTest
  @MethodSource("transports")
  void an_http1_client_is_served_on_the_same_port(final Supplier<Transport> factory)
      throws Exception {
    final SSLContext context = sslContext();
    final Server server = tlsServer(factory, context);

    final HttpResponse<String> response =
        client(context, HttpClient.Version.HTTP_1_1)
            .send(
                HttpRequest.newBuilder(uri(server, "/old")).build(),
                HttpResponse.BodyHandlers.ofString());

    assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_1_1);
    assertThat(response.body()).isEqualTo("hello from HTTP/1.1 /old");
  }

  // ---- raw frames over cleartext ---------------------------------------------------------------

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

  /** :method GET, :scheme http, :path /, :authority localhost (literal, no Huffman). */
  private static byte[] getRequestBlock() {
    final byte[] host = "localhost".getBytes(StandardCharsets.US_ASCII);
    final ByteArrayOutputStream block = new ByteArrayOutputStream();
    block.write(0x82);
    block.write(0x86);
    block.write(0x84);
    block.write(0x41);
    block.write(host.length);
    block.writeBytes(host);
    return block.toByteArray();
  }

  private Socket connectRaw(final Server server) throws IOException {
    final Socket socket = rawClient(server.localAddress());
    socket.getOutputStream().write(PREFACE);
    writeFrame(socket.getOutputStream(), 0x4, 0, 0, new byte[0]);
    return socket;
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_cleartext_request_with_prior_knowledge_gets_headers_and_data(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        Http2Server.start(transport, ANY_PORT, TransportConfig.defaults(), handler());
    try (Socket socket = connectRaw(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      writeFrame(socket.getOutputStream(), 0x1, 0x5, 1, getRequestBlock());

      boolean sawSettings = false;
      boolean sawAck = false;
      byte[] headers = null;
      final ByteArrayOutputStream data = new ByteArrayOutputStream();
      boolean ended = false;
      while (!ended) {
        final Frame frame = readFrame(in);
        switch (frame.type()) {
          case 0x4 -> {
            if ((frame.flags() & 0x1) != 0) {
              sawAck = true;
            } else {
              sawSettings = true;
            }
          }
          case 0x1 -> headers = frame.payload();
          case 0x0 -> {
            data.writeBytes(frame.payload());
            ended = (frame.flags() & 0x1) != 0;
          }
          default -> {}
        }
      }

      assertThat(sawSettings).isTrue();
      assertThat(sawAck).isTrue();
      assertThat(headers[0] & 0xFF).as(":status 200 as a static table index").isEqualTo(0x88);
      assertThat(data.toString(StandardCharsets.US_ASCII)).isEqualTo("hello from HTTP/2.0 /");
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_ping_is_answered_with_the_same_payload(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server server =
        Http2Server.start(transport, ANY_PORT, TransportConfig.defaults(), handler());
    try (Socket socket = connectRaw(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      final byte[] payload = {1, 2, 3, 4, 5, 6, 7, 8};
      writeFrame(socket.getOutputStream(), 0x6, 0, 0, payload);

      Frame frame;
      do {
        frame = readFrame(in);
      } while (frame.type() != 0x6);

      assertThat(frame.flags() & 0x1).isEqualTo(1);
      assertThat(frame.payload()).isEqualTo(payload);
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void a_protocol_violation_ends_the_connection_with_goaway(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server server =
        Http2Server.start(transport, ANY_PORT, TransportConfig.defaults(), handler());
    try (Socket socket = connectRaw(server)) {
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      writeFrame(socket.getOutputStream(), 0x0, 0, 0, new byte[] {1});

      Frame frame;
      do {
        frame = readFrame(in);
      } while (frame.type() != 0x7);

      final int errorCode = java.nio.ByteBuffer.wrap(frame.payload(), 4, 4).getInt();
      assertThat(errorCode).isEqualTo(0x1);
      assertThat(in.read()).as("connection closed after GOAWAY").isEqualTo(-1);
    }
  }

  @ParameterizedTest
  @MethodSource("transports")
  void http2_only_mode_rejects_other_protocols_with_goaway(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server server =
        transport.bind(
            ANY_PORT,
            TransportConfig.defaults(),
            Http2Server.http2OnlyInitializer(HttpLimits.defaults(), handler()));
    try (Socket socket = rawClient(server.localAddress())) {
      socket
          .getOutputStream()
          .write("GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      Frame frame;
      do {
        frame = readFrame(in);
      } while (frame.type() != 0x7);

      assertThat(java.nio.ByteBuffer.wrap(frame.payload(), 4, 4).getInt()).isEqualTo(0x1);
    }
  }
}
