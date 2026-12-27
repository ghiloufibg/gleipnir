package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.closedByPeer;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.websocket.WebSocketEchoServer;
import dev.gleipnir.http.HttpResponse;
import dev.gleipnir.websocket.WebSocketAcceptor;
import dev.gleipnir.websocket.WebSocketClient;
import dev.gleipnir.websocket.WebSocketConfig;
import dev.gleipnir.websocket.WebSocketListener;
import dev.gleipnir.websocket.WebSocketServer;
import dev.gleipnir.websocket.WebSocketSession;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** WebSocket on both transports: JDK client interop, our own client, and protocol violations. */
class WebSocketIntegrationTest {

  private static final String KEY = "dGhlIHNhbXBsZSBub25jZQ==";

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private Server echo(final Supplier<Transport> factory) {
    transport = factory.get();
    return WebSocketEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
  }

  private static String hostPort(final Server server) {
    final InetSocketAddress address = (InetSocketAddress) server.localAddress();
    return address.getAddress().getHostAddress() + ":" + address.getPort();
  }

  /** Collects what a JDK WebSocket client receives. */
  private static final class Collector implements WebSocket.Listener {
    final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
    private final StringBuilder text = new StringBuilder();
    private final ByteArrayOutputStream binary = new ByteArrayOutputStream();

    @Override
    public CompletionStage<?> onText(
        final WebSocket ws, final CharSequence data, final boolean last) {
      text.append(data);
      if (last) {
        received.add(text.toString());
        text.setLength(0);
      }
      ws.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onBinary(
        final WebSocket ws, final ByteBuffer data, final boolean last) {
      final byte[] bytes = new byte[data.remaining()];
      data.get(bytes);
      binary.writeBytes(bytes);
      if (last) {
        received.add(binary.toByteArray());
        binary.reset();
      }
      ws.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onPong(final WebSocket ws, final ByteBuffer message) {
      final byte[] bytes = new byte[message.remaining()];
      message.get(bytes);
      received.add(new Pong(bytes));
      ws.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(final WebSocket ws, final int code, final String reason) {
      received.add(new Closed(code, reason));
      return null;
    }

    Object next() throws InterruptedException {
      final Object item = received.poll(10, TimeUnit.SECONDS);
      if (item == null) {
        throw new AssertionError("nothing received within 10s");
      }
      return item;
    }
  }

  private record Pong(byte[] payload) {}

  private record Closed(int code, String reason) {}

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_jdk_websocket_client_echoes_text_binary_fragments_and_pings(
      final Supplier<Transport> factory) throws Exception {
    final Server server = echo(factory);
    final Collector collector = new Collector();
    final WebSocket socket =
        java.net.http.HttpClient.newHttpClient()
            .newWebSocketBuilder()
            .buildAsync(URI.create("ws://" + hostPort(server) + "/chat"), collector)
            .get(10, TimeUnit.SECONDS);
    final byte[] large = new byte[3_000_000];
    new Random(8).nextBytes(large);

    socket.sendText("héllo wörld", true).get(5, TimeUnit.SECONDS);
    assertThat(collector.next()).isEqualTo("héllo wörld");

    socket.sendBinary(ByteBuffer.wrap(large), true).get(10, TimeUnit.SECONDS);
    assertThat((byte[]) collector.next()).isEqualTo(large);

    socket.sendText("one ", false).get(5, TimeUnit.SECONDS);
    socket.sendText("two ", false).get(5, TimeUnit.SECONDS);
    socket.sendText("three", true).get(5, TimeUnit.SECONDS);
    assertThat(collector.next()).isEqualTo("one two three");

    socket.sendPing(ByteBuffer.wrap(new byte[] {1, 2, 3})).get(5, TimeUnit.SECONDS);
    assertThat(((Pong) collector.next()).payload()).containsExactly(1, 2, 3);

    socket.sendClose(1000, "done").get(5, TimeUnit.SECONDS);
    final Closed closed = (Closed) collector.next();
    assertThat(closed.code()).isEqualTo(1000);
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  private WebSocketSession connectWith(
      final Server server,
      final WebSocketConfig config,
      final BlockingQueue<String> texts,
      final BlockingQueue<byte[]> binaries) {
    return WebSocketClient.connect(
        init -> transport.connect(server.localAddress(), TransportConfig.defaults(), init),
        hostPort(server),
        "/",
        config,
        new WebSocketListener() {
          @Override
          public void onText(final WebSocketSession s, final String text) {
            texts.add(text);
          }

          @Override
          public void onBinary(final WebSocketSession s, final byte[] data) {
            binaries.add(data);
          }
        });
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void permessage_deflate_carries_text_and_binary_in_both_directions(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        WebSocketEchoServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            WebSocketConfig.defaults().withCompression(true));
    final BlockingQueue<String> texts = new LinkedBlockingQueue<>();
    final BlockingQueue<byte[]> binaries = new LinkedBlockingQueue<>();
    final WebSocketSession session =
        connectWith(server, WebSocketConfig.defaults().withCompression(true), texts, binaries);
    final String sentence = "compressible compressible compressible ".repeat(500);
    final byte[] blob = new byte[100_000];
    new Random(7).nextBytes(blob);

    assertThat(session.isCompressed()).isTrue();
    for (int i = 0; i < 5; i++) {
      session.sendText(sentence + i);
      assertThat(texts.poll(10, TimeUnit.SECONDS)).isEqualTo(sentence + i);
    }
    session.sendBinary(blob);
    assertThat(binaries.poll(10, TimeUnit.SECONDS)).isEqualTo(blob);
    session.sendText("");
    assertThat(texts.poll(10, TimeUnit.SECONDS)).isEmpty();
    session.sendText("héllo €uro 😀");
    assertThat(texts.poll(10, TimeUnit.SECONDS)).isEqualTo("héllo €uro 😀");
    session.close();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void concurrent_senders_keep_the_compression_window_in_step(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server server =
        WebSocketEchoServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            WebSocketConfig.defaults().withCompression(true));
    final BlockingQueue<String> texts = new LinkedBlockingQueue<>();
    final WebSocketSession session =
        connectWith(
            server,
            WebSocketConfig.defaults().withCompression(true),
            texts,
            new LinkedBlockingQueue<>());
    final int senders = 4;
    final int perSender = 50;

    final List<Thread> threads = new java.util.ArrayList<>();
    for (int t = 0; t < senders; t++) {
      final int id = t;
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    for (int i = 0; i < perSender; i++) {
                      session.sendText(("message " + id + "/" + i + " ").repeat(40));
                    }
                  }));
    }
    for (final Thread thread : threads) {
      thread.join();
    }

    final java.util.Set<String> seen = new java.util.HashSet<>();
    for (int i = 0; i < senders * perSender; i++) {
      final String text = texts.poll(10, TimeUnit.SECONDS);
      assertThat(text).isNotNull();
      seen.add(text);
    }
    assertThat(seen).hasSize(senders * perSender);
    session.close();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void compression_is_used_only_when_both_sides_agree(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server compressing =
        WebSocketEchoServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            WebSocketConfig.defaults().withCompression(true));
    final Server plain = WebSocketEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final BlockingQueue<String> texts = new LinkedBlockingQueue<>();
    final BlockingQueue<byte[]> binaries = new LinkedBlockingQueue<>();

    final WebSocketSession clientWithout =
        connectWith(compressing, WebSocketConfig.defaults(), texts, binaries);
    final WebSocketSession serverWithout =
        connectWith(plain, WebSocketConfig.defaults().withCompression(true), texts, binaries);

    assertThat(clientWithout.isCompressed()).isFalse();
    assertThat(serverWithout.isCompressed()).isFalse();
    serverWithout.sendText("still works");
    assertThat(texts.poll(10, TimeUnit.SECONDS)).isEqualTo("still works");
    clientWithout.close();
    serverWithout.close();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_compressed_message_that_inflates_past_the_limit_closes_with_1009(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        WebSocketEchoServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            WebSocketConfig.defaults().withCompression(true).withMaxMessageBytes(100_000));
    final AtomicReference<Integer> closeCode = new AtomicReference<>();
    final WebSocketSession session =
        WebSocketClient.connect(
            init -> transport.connect(server.localAddress(), TransportConfig.defaults(), init),
            hostPort(server),
            "/",
            WebSocketConfig.defaults().withCompression(true),
            new WebSocketListener() {
              @Override
              public void onClose(final WebSocketSession s, final int code, final String reason) {
                closeCode.set(code);
              }
            });

    session.sendBinary(new byte[5_000_000]);

    await(Duration.ofSeconds(10), () -> closeCode.get() != null);
    assertThat(closeCode.get()).isEqualTo(1009);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_gleipnir_client_and_server_exchange_messages_and_close_cleanly(
      final Supplier<Transport> factory) throws Exception {
    final Server server = echo(factory);
    final BlockingQueue<String> texts = new LinkedBlockingQueue<>();
    final BlockingQueue<byte[]> binaries = new LinkedBlockingQueue<>();
    final AtomicReference<Integer> closeCode = new AtomicReference<>();

    final WebSocketSession session =
        WebSocketClient.connect(
            transport,
            server.localAddress(),
            TransportConfig.defaults(),
            "/",
            new WebSocketListener() {
              @Override
              public void onText(final WebSocketSession s, final String text) {
                texts.add(text);
              }

              @Override
              public void onBinary(final WebSocketSession s, final byte[] data) {
                binaries.add(data);
              }

              @Override
              public void onClose(final WebSocketSession s, final int code, final String reason) {
                closeCode.set(code);
              }
            });

    session.sendText("ping-pong");
    session.sendBinary(new byte[] {9, 8, 7});
    assertThat(texts.poll(10, TimeUnit.SECONDS)).isEqualTo("ping-pong");
    assertThat(binaries.poll(10, TimeUnit.SECONDS)).containsExactly(9, 8, 7);
    session.close(1000, "bye");

    await(Duration.ofSeconds(5), () -> closeCode.get() != null);
    assertThat(closeCode.get()).isEqualTo(1000);
    assertThat(session.isOpen()).isFalse();
    assertThatThrownBy(() -> session.sendText("late")).isInstanceOf(GleipnirChannelException.class);
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_acceptor_can_refuse_a_connection_and_see_the_request(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final List<String> paths = new CopyOnWriteArrayList<>();
    final WebSocketAcceptor acceptor =
        request -> {
          paths.add(request.path());
          return request.path().equals("/allowed") ? new WebSocketListener() {} : null;
        };
    final Server server =
        WebSocketServer.start(transport, ANY_PORT, TransportConfig.defaults(), acceptor);

    final WebSocketSession ok =
        WebSocketClient.connect(
            transport,
            server.localAddress(),
            TransportConfig.defaults(),
            "/allowed",
            new WebSocketListener() {});
    assertThat(ok.isOpen()).isTrue();
    ok.close();
    assertThatThrownBy(
            () ->
                WebSocketClient.connect(
                    transport,
                    server.localAddress(),
                    TransportConfig.defaults(),
                    "/forbidden",
                    new WebSocketListener() {}))
        .isInstanceOf(GleipnirChannelException.class)
        .hasMessageContaining("403");
    assertThat(paths).containsExactly("/allowed", "/forbidden");
  }

  private static String handshake(final String extraHeaders, final String version) {
    return "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        + "Sec-WebSocket-Key: "
        + KEY
        + "\r\nSec-WebSocket-Version: "
        + version
        + "\r\n"
        + extraHeaders
        + "\r\n";
  }

  private static String readHead(final Socket socket) throws IOException {
    final InputStream in = socket.getInputStream();
    final ByteArrayOutputStream head = new ByteArrayOutputStream();
    while (!head.toString(StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n")) {
      final int b = in.read();
      if (b < 0) {
        break;
      }
      head.write(b);
    }
    return head.toString(StandardCharsets.ISO_8859_1);
  }

  private static void write(final Socket socket, final byte[]... parts) throws IOException {
    for (final byte[] part : parts) {
      socket.getOutputStream().write(part);
    }
    socket.getOutputStream().flush();
  }

  private static byte[] maskedFrame(final int firstByte, final byte[] payload) {
    final byte[] key = {5, 6, 7, 8};
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(firstByte);
    if (payload.length < 126) {
      out.write(0x80 | payload.length);
    } else {
      out.write(0x80 | 126);
      out.write(payload.length >> 8);
      out.write(payload.length);
    }
    out.writeBytes(key);
    for (int i = 0; i < payload.length; i++) {
      out.write(payload[i] ^ key[i & 3]);
    }
    return out.toByteArray();
  }

  /** Reads one server frame (unmasked, short) and returns its opcode and payload. */
  private static byte[][] readFrame(final Socket socket) throws IOException {
    final InputStream in = socket.getInputStream();
    final int first = in.read();
    if (first < 0) {
      return null;
    }
    final int length = in.read() & 0x7F;
    final byte[] payload = in.readNBytes(length);
    return new byte[][] {{(byte) first}, payload};
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void bad_handshakes_are_answered_with_the_right_status(final Supplier<Transport> factory)
      throws IOException {
    final Server server = echo(factory);
    final String[][] cases = {
      {handshake("", "8"), "426"},
      {handshake("", "13").replace("Sec-WebSocket-Key: " + KEY, "Sec-WebSocket-Key: bogus"), "400"},
      {handshake("", "13").replace("Connection: Upgrade", "Connection: keep-alive"), "400"},
      {handshake("", "13").replace("GET", "POST"), "400"},
      {"GET /plain HTTP/1.1\r\nHost: x\r\n\r\n", "426"},
    };

    for (final String[] testCase : cases) {
      try (Socket socket = rawClient(server.localAddress())) {
        write(socket, testCase[0].getBytes(StandardCharsets.ISO_8859_1));
        assertThat(readHead(socket)).startsWith("HTTP/1.1 " + testCase[1]);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_successful_handshake_returns_the_rfc_accept_key_and_works_with_pipelined_frames(
      final Supplier<Transport> factory) throws IOException {
    final Server server = echo(factory);

    try (Socket socket = rawClient(server.localAddress())) {
      write(
          socket,
          handshake("", "13").getBytes(StandardCharsets.ISO_8859_1),
          maskedFrame(0x81, "early".getBytes(StandardCharsets.UTF_8)));
      final String head = readHead(socket);

      assertThat(head)
          .startsWith("HTTP/1.1 101")
          .contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
      final byte[][] echoed = readFrame(socket);
      assertThat(echoed[0][0]).isEqualTo((byte) 0x81);
      assertThat(new String(echoed[1], StandardCharsets.UTF_8)).isEqualTo("early");
    }
  }

  private void expectCloseCode(final Server server, final int expected, final byte[]... frames)
      throws IOException {
    try (Socket socket = rawClient(server.localAddress())) {
      write(socket, handshake("", "13").getBytes(StandardCharsets.ISO_8859_1));
      readHead(socket);
      write(socket, frames);
      byte[][] frame;
      do {
        frame = readFrame(socket);
      } while (frame != null && (frame[0][0] & 0x0F) != 0x8);
      assertThat(frame).as("close frame").isNotNull();
      final int code = ((frame[1][0] & 0xFF) << 8) | (frame[1][1] & 0xFF);
      assertThat(code).isEqualTo(expected);
      assertThat(closedByPeer(socket, Duration.ofSeconds(5))).isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void protocol_violations_close_the_connection_with_the_proper_code(
      final Supplier<Transport> factory) throws IOException {
    final Server server = echo(factory);

    expectCloseCode(server, 1002, new byte[] {(byte) 0x81, 0x01, 'x'});
    expectCloseCode(server, 1002, maskedFrame(0xC1, new byte[] {1}));
    expectCloseCode(server, 1002, maskedFrame(0x83, new byte[0]));
    expectCloseCode(server, 1002, maskedFrame(0x09, new byte[0]));
    expectCloseCode(server, 1002, maskedFrame(0x80, "orphan".getBytes(StandardCharsets.UTF_8)));
    expectCloseCode(
        server,
        1002,
        maskedFrame(0x01, "a".getBytes(StandardCharsets.UTF_8)),
        maskedFrame(0x81, "b".getBytes(StandardCharsets.UTF_8)));
    expectCloseCode(
        server, 1007, maskedFrame(0x81, new byte[] {(byte) 0xCE, (byte) 0xBA, (byte) 0xFF}));
    expectCloseCode(
        server,
        1007,
        maskedFrame(0x01, new byte[] {(byte) 0xCE}),
        maskedFrame(0x80, new byte[] {(byte) 0x41}));
    expectCloseCode(server, 1002, maskedFrame(0x88, new byte[] {0x03, (byte) 0xED}));
    expectCloseCode(server, 1002, maskedFrame(0x88, new byte[] {0x00}));
    expectCloseCode(server, 1000, maskedFrame(0x88, new byte[] {0x03, (byte) 0xE8}));
    expectCloseCode(server, 1000, maskedFrame(0x88, new byte[0]));
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void messages_over_the_limit_close_with_1009(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        transport.bind(
            ANY_PORT,
            TransportConfig.defaults(),
            WebSocketServer.initializer(
                request -> new WebSocketListener() {},
                request -> HttpResponse.text(404, "no"),
                WebSocketConfig.defaults().withMaxMessageBytes(1000)));

    expectCloseCode(server, 1009, maskedFrame(0x82, new byte[1001]));
    expectCloseCode(
        server,
        1009,
        maskedFrame(0x02, new byte[600]),
        maskedFrame(0x00, new byte[600]),
        maskedFrame(0x80, new byte[10]));
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_server_shutdown_sends_going_away_to_open_connections(final Supplier<Transport> factory)
      throws Exception {
    final Server server = echo(factory);
    final AtomicReference<Integer> code = new AtomicReference<>();
    WebSocketClient.connect(
        transport,
        server.localAddress(),
        TransportConfig.defaults(),
        "/",
        new WebSocketListener() {
          @Override
          public void onClose(final WebSocketSession s, final int closeCode, final String reason) {
            code.set(closeCode);
          }
        });
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 1);

    server.shutdown(Duration.ofSeconds(5));

    await(Duration.ofSeconds(5), () -> code.get() != null);
    assertThat(code.get()).isEqualTo(1001);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_listener_that_throws_gets_on_error_and_the_connection_closes_with_1011(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Server server =
        WebSocketServer.start(
            transport,
            ANY_PORT,
            TransportConfig.defaults(),
            request ->
                new WebSocketListener() {
                  @Override
                  public void onText(final WebSocketSession s, final String text) {
                    throw new IllegalStateException("listener failure");
                  }

                  @Override
                  public void onError(final WebSocketSession s, final Throwable cause) {
                    error.set(cause);
                  }
                });

    expectCloseCode(server, 1011, maskedFrame(0x81, "x".getBytes(StandardCharsets.UTF_8)));
    assertThat(error.get()).isInstanceOf(IllegalStateException.class);
  }
}
