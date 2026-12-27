package dev.gleipnir.tls;

import static dev.gleipnir.tls.TlsFixtures.ANY_PORT;
import static dev.gleipnir.tls.TlsFixtures.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirTlsException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.PooledBufferAllocator;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TlsTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  private static final class Echo implements ChannelHandler {
    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      ctx.writeAndFlush(msg);
    }
  }

  private static final class Collector implements ChannelHandler {
    private final BlockingQueue<byte[]> chunks = new LinkedBlockingQueue<>();

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      final Buffer buffer = (Buffer) msg;
      chunks.add(buffer.toByteArray());
      buffer.release();
    }

    byte[] take(final int length) throws InterruptedException {
      final ByteArrayOutputStream collected = new ByteArrayOutputStream();
      while (collected.size() < length) {
        final byte[] chunk = chunks.poll(10, TimeUnit.SECONDS);
        if (chunk == null) {
          throw new AssertionError("only " + collected.size() + " of " + length + " bytes arrived");
        }
        collected.writeBytes(chunk);
      }
      return collected.toByteArray();
    }
  }

  private Server echoServer(
      final Supplier<Transport> factory, final SSLContext context, final TransportConfig config) {
    transport = factory.get();
    return Tls.bind(
        transport, context, ANY_PORT, config, channel -> channel.pipeline().addLast(new Echo()));
  }

  private static SSLSocket jdkClient(final SSLContext context, final Server server)
      throws IOException {
    final java.net.InetSocketAddress address = (java.net.InetSocketAddress) server.localAddress();
    final SSLSocket socket =
        (SSLSocket)
            context.getSocketFactory().createSocket(address.getAddress(), address.getPort());
    socket.setSoTimeout(10_000);
    socket.startHandshake();
    return socket;
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transportsAndProtocols")
  void a_jdk_client_gets_its_data_echoed_through_a_gleipnir_tls_server(
      final Supplier<Transport> factory, final String protocol) throws Exception {
    final Server server =
        echoServer(factory, TlsFixtures.serverContext(protocol), TransportConfig.defaults());
    final byte[] large = new byte[1_000_000];
    new Random(3).nextBytes(large);

    try (SSLSocket client = jdkClient(TlsFixtures.clientContext(protocol), server)) {
      assertThat(client.getSession().getProtocol()).isEqualTo(protocol);
      client.getOutputStream().write(new byte[] {1, 2, 3});
      assertThat(new DataInputStream(client.getInputStream()).readNBytes(3))
          .containsExactly(1, 2, 3);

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
      assertThat(new DataInputStream(client.getInputStream()).readNBytes(large.length))
          .isEqualTo(large);
      writer.join();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transportsAndProtocols")
  void a_gleipnir_client_talks_to_a_gleipnir_server(
      final Supplier<Transport> factory, final String protocol) throws Exception {
    final Server server =
        echoServer(factory, TlsFixtures.serverContext(protocol), TransportConfig.defaults());
    final Collector collector = new Collector();

    final Channel client =
        Tls.connect(
            transport,
            TlsFixtures.clientContext(protocol),
            server.localAddress(),
            TransportConfig.defaults(),
            channel -> channel.pipeline().addLast(collector));
    final byte[] payload = new byte[300_000];
    new Random(4).nextBytes(payload);
    client.writeAndFlush(Buffer.wrap(payload.clone()));

    assertThat(collector.take(payload.length)).isEqualTo(payload);
    client.close();
    assertThat(client.closeFuture().get(5, TimeUnit.SECONDS)).isNull();
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transportsAndProtocols")
  void a_gleipnir_client_talks_to_a_jdk_tls_server(
      final Supplier<Transport> factory, final String protocol) throws Exception {
    transport = factory.get();
    final SSLContext serverContext = TlsFixtures.serverContext(protocol);
    try (SSLServerSocket jdkServer =
        (SSLServerSocket)
            serverContext
                .getServerSocketFactory()
                .createServerSocket(0, 5, java.net.InetAddress.getLoopbackAddress())) {
      final CompletableFuture<Void> served = new CompletableFuture<>();
      Thread.ofVirtual()
          .start(
              () -> {
                try (Socket peer = jdkServer.accept()) {
                  final byte[] data = new DataInputStream(peer.getInputStream()).readNBytes(5);
                  peer.getOutputStream().write(data);
                  peer.getOutputStream().flush();
                  served.complete(null);
                  peer.getInputStream().read();
                } catch (final IOException e) {
                  served.completeExceptionally(e);
                }
              });
      final Collector collector = new Collector();

      final Channel client =
          Tls.connect(
              transport,
              TlsFixtures.clientContext(protocol),
              jdkServer.getLocalSocketAddress(),
              TransportConfig.defaults(),
              channel -> channel.pipeline().addLast(collector));
      client.writeAndFlush(Buffer.wrap(new byte[] {9, 8, 7, 6, 5}));

      assertThat(collector.take(5)).containsExactly(9, 8, 7, 6, 5);
      served.get(5, TimeUnit.SECONDS);
      client.close();
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void a_client_that_does_not_trust_the_server_certificate_fails_the_handshake(
      final Supplier<Transport> factory) {
    final Server server =
        echoServer(factory, TlsFixtures.serverContext("TLSv1.3"), TransportConfig.defaults());

    assertThatThrownBy(
            () ->
                Tls.connect(
                    transport,
                    TlsFixtures.untrustingClientContext("TLSv1.3"),
                    server.localAddress(),
                    TransportConfig.defaults(),
                    channel -> {}))
        .isInstanceOf(GleipnirTlsException.class);

    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
    assertThat(goodClientWorks(server)).isTrue();
  }

  private boolean goodClientWorks(final Server server) {
    try (SSLSocket client = jdkClient(TlsFixtures.clientContext("TLSv1.3"), server)) {
      client.getOutputStream().write(7);
      return client.getInputStream().read() == 7;
    } catch (final IOException e) {
      return false;
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void plain_text_garbage_sent_to_a_tls_server_is_rejected(final Supplier<Transport> factory)
      throws Exception {
    final Server server =
        echoServer(factory, TlsFixtures.serverContext("TLSv1.3"), TransportConfig.defaults());

    try (Socket plain = new Socket()) {
      plain.connect(server.localAddress(), 5000);
      plain.setSoTimeout(5000);
      plain.getOutputStream().write("GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes());
      plain.getOutputStream().flush();
      try {
        while (plain.getInputStream().read() != -1) {
          // drain a possible alert record until the server closes
        }
      } catch (final IOException reset) {
        // a reset is as good as a close here
      }
    }

    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
    assertThat(goodClientWorks(server)).isTrue();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void a_silent_connection_is_dropped_when_the_handshake_times_out(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        Tls.bind(
            transport,
            TlsFixtures.serverContext("TLSv1.3"),
            TlsOptions.defaults().withHandshakeTimeout(Duration.ofMillis(400)),
            ANY_PORT,
            TransportConfig.defaults(),
            channel -> channel.pipeline().addLast(new Echo()));

    try (Socket silent = new Socket()) {
      silent.connect(server.localAddress(), 5000);
      silent.setSoTimeout(5000);
      final long start = System.nanoTime();
      try {
        assertThat(silent.getInputStream().read()).isIn(-1, 21);
      } catch (final IOException reset) {
        // closed with a reset
      }
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
    }
    await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void mutual_tls_requires_a_client_certificate(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Server server =
        Tls.bind(
            transport,
            TlsFixtures.serverContext("TLSv1.3"),
            TlsOptions.defaults().withClientAuth(true),
            ANY_PORT,
            TransportConfig.defaults(),
            channel -> channel.pipeline().addLast(new Echo()));

    try (SSLSocket withCert = jdkClient(TlsFixtures.clientContext("TLSv1.3"), server)) {
      withCert.getOutputStream().write(5);
      assertThat(withCert.getInputStream().read()).isEqualTo(5);
    }
    final AtomicInteger outcome = new AtomicInteger();
    try (SSLSocket withoutCert =
        jdkClient(TlsFixtures.clientContextWithoutCertificate("TLSv1.3"), server)) {
      withoutCert.getOutputStream().write(5);
      outcome.set(withoutCert.getInputStream().read());
    } catch (final IOException expected) {
      // TLS 1.3 completes the client's handshake before the server rejects the missing
      // certificate, so the rejection arrives as an alert (SSLException) or, if the server closes
      // with the client's byte unread, as a connection reset (SocketException).
      outcome.set(-2);
    }
    assertThat(outcome.get()).isIn(-1, -2);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void closing_a_channel_sends_close_notify_so_the_peer_sees_a_clean_end(
      final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Server server =
        Tls.bind(
            transport,
            TlsFixtures.serverContext("TLSv1.3"),
            ANY_PORT,
            TransportConfig.defaults(),
            channel ->
                channel
                    .pipeline()
                    .addLast(
                        new ChannelHandler() {
                          @Override
                          public void channelRead(final ChannelContext ctx, final Object msg) {
                            ctx.write(msg);
                            ctx.flush();
                            ctx.close();
                          }
                        }));

    try (SSLSocket client = jdkClient(TlsFixtures.clientContext("TLSv1.3"), server)) {
      client.getOutputStream().write(new byte[] {4, 2});
      final DataInputStream in = new DataInputStream(client.getInputStream());

      assertThat(in.readNBytes(2)).containsExactly(4, 2);
      assertThat(in.read()).isEqualTo(-1);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void many_concurrent_tls_clients_are_served(final Supplier<Transport> factory) throws Exception {
    final Server server =
        echoServer(factory, TlsFixtures.serverContext("TLSv1.3"), TransportConfig.defaults());
    final int clients = 30;
    final boolean[] ok = new boolean[clients];
    final Thread[] threads = new Thread[clients];
    for (int i = 0; i < clients; i++) {
      final int id = i;
      threads[i] =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (SSLSocket client =
                        jdkClient(TlsFixtures.clientContext("TLSv1.3"), server)) {
                      final byte[] data = new byte[20_000 + id];
                      Arrays.fill(data, (byte) id);
                      client.getOutputStream().write(data);
                      ok[id] =
                          Arrays.equals(
                              new DataInputStream(client.getInputStream()).readNBytes(data.length),
                              data);
                    } catch (final IOException e) {
                      ok[id] = false;
                    }
                  });
    }
    for (final Thread thread : threads) {
      thread.join(60_000);
    }

    assertThat(ok).containsOnly(true);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.tls.TlsFixtures#transports")
  void tls_with_pooled_buffers_leaves_no_buffer_behind(final Supplier<Transport> factory)
      throws Exception {
    try (PooledBufferAllocator allocator = new PooledBufferAllocator()) {
      final TransportConfig config = TransportConfig.builder().allocator(allocator).build();
      final Server server = echoServer(factory, TlsFixtures.serverContext("TLSv1.3"), config);
      final Collector collector = new Collector();

      final Channel client =
          Tls.connect(
              transport,
              TlsFixtures.clientContext("TLSv1.3"),
              server.localAddress(),
              config,
              channel -> channel.pipeline().addLast(collector));
      for (int i = 0; i < 100; i++) {
        client.writeAndFlush(Buffer.wrap(new byte[5000]));
      }
      collector.take(500_000);
      client.close();
      await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);
      try (SSLSocket abrupt = jdkClient(TlsFixtures.clientContext("TLSv1.3"), server)) {
        abrupt.getOutputStream().write(new byte[100_000]);
      }
      await(Duration.ofSeconds(5), () -> server.activeConnections() == 0);

      await(Duration.ofSeconds(10), () -> allocator.outstandingBuffers() == 0);
      assertThat(allocator.leakedBuffers()).isZero();
      assertThat(allocator.totalAllocations()).isPositive();
    }
  }
}
