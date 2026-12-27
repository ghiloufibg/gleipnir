package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.PooledBufferAllocator;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Datagram;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.examples.udp.UdpEchoServer;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** UDP on both transports. */
class UdpTest {

  private Transport transport;

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
  }

  /** A UDP endpoint that collects everything it receives. */
  private Channel client(final BlockingQueue<Datagram> received, final TransportConfig config) {
    return transport.bindDatagram(
        ANY_PORT,
        config,
        channel ->
            channel
                .pipeline()
                .addLast(
                    new ChannelHandler() {
                      @Override
                      public void channelRead(final ChannelContext ctx, final Object msg) {
                        received.add((Datagram) msg);
                      }
                    }));
  }

  private static Datagram datagram(final SocketAddress peer, final byte[] payload) {
    return new Datagram(peer, Buffer.copyOf(payload));
  }

  private static byte[] bytes(final Datagram datagram) {
    return datagram.content().toByteArray();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_datagram_is_echoed_to_the_sender(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final BlockingQueue<Datagram> received = new LinkedBlockingQueue<>();
    final Channel client = client(received, TransportConfig.defaults());

    client.writeAndFlush(
        datagram(server.localAddress(), "hello udp".getBytes(StandardCharsets.UTF_8)));

    final Datagram reply = received.poll(5, TimeUnit.SECONDS);
    assertThat(reply).isNotNull();
    assertThat(new String(bytes(reply), StandardCharsets.UTF_8)).isEqualTo("hello udp");
    assertThat(((InetSocketAddress) reply.peer()).getPort())
        .isEqualTo(((InetSocketAddress) server.localAddress()).getPort());
    assertThat(client.remoteAddress()).isNull();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void large_datagrams_and_many_in_a_row_survive_on_loopback(final Supplier<Transport> factory)
      throws Exception {
    transport = factory.get();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final BlockingQueue<Datagram> received = new LinkedBlockingQueue<>();
    final Channel client = client(received, TransportConfig.defaults());
    final Random random = new Random(3);

    for (int i = 0; i < 100; i++) {
      final byte[] payload = new byte[i % 10 == 0 ? 8000 : 1 + random.nextInt(1200)];
      random.nextBytes(payload);
      client.writeAndFlush(datagram(server.localAddress(), payload));
      final Datagram reply = received.poll(5, TimeUnit.SECONDS);
      assertThat(reply).as("reply %d", i).isNotNull();
      assertThat(bytes(reply)).isEqualTo(payload);
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void replies_go_back_to_the_right_client(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final BlockingQueue<Datagram> first = new LinkedBlockingQueue<>();
    final BlockingQueue<Datagram> second = new LinkedBlockingQueue<>();
    final Channel clientA = client(first, TransportConfig.defaults());
    final Channel clientB = client(second, TransportConfig.defaults());

    clientA.writeAndFlush(datagram(server.localAddress(), new byte[] {1}));
    clientB.writeAndFlush(datagram(server.localAddress(), new byte[] {2}));

    assertThat(bytes(first.poll(5, TimeUnit.SECONDS))).containsExactly(1);
    assertThat(bytes(second.poll(5, TimeUnit.SECONDS))).containsExactly(2);
    assertThat(first.poll(200, TimeUnit.MILLISECONDS)).isNull();
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void the_jdk_datagram_socket_interoperates(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final InetSocketAddress address = (InetSocketAddress) server.localAddress();

    try (DatagramSocket socket = new DatagramSocket()) {
      socket.setSoTimeout(5000);
      final byte[] out = "from the jdk".getBytes(StandardCharsets.UTF_8);
      socket.send(
          new DatagramPacket(out, out.length, InetAddress.getLoopbackAddress(), address.getPort()));
      final DatagramPacket in = new DatagramPacket(new byte[100], 100);
      socket.receive(in);
      assertThat(new String(in.getData(), 0, in.getLength(), StandardCharsets.UTF_8))
          .isEqualTo("from the jdk");
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void pooled_buffers_are_all_released(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final PooledBufferAllocator allocator = new PooledBufferAllocator();
    final TransportConfig config = TransportConfig.builder().allocator(allocator).build();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, config);
    final BlockingQueue<Datagram> received = new LinkedBlockingQueue<>();
    final Channel client = client(received, config);

    for (int i = 0; i < 20; i++) {
      client.writeAndFlush(
          new Datagram(server.localAddress(), allocator.buffer(64).writeBytes(new byte[64])));
      final Datagram reply = received.poll(5, TimeUnit.SECONDS);
      assertThat(reply).isNotNull();
      reply.content().release();
    }

    Fixtures.await(Duration.ofSeconds(5), () -> allocator.outstandingBuffers() == 0);
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void writing_to_a_closed_channel_fails(final Supplier<Transport> factory) throws Exception {
    transport = factory.get();
    final Channel server = UdpEchoServer.start(transport, ANY_PORT, TransportConfig.defaults());
    final BlockingQueue<Datagram> received = new LinkedBlockingQueue<>();
    final Channel client = client(received, TransportConfig.defaults());

    client.close();
    Fixtures.await(Duration.ofSeconds(5), () -> !client.isActive());

    assertThatThrownBy(() -> client.writeAndFlush(datagram(server.localAddress(), new byte[1])))
        .isInstanceOf(GleipnirChannelException.class);
  }
}
