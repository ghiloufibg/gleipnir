package dev.gleipnir.examples;

import static dev.gleipnir.examples.Fixtures.ANY_PORT;
import static dev.gleipnir.examples.Fixtures.await;
import static dev.gleipnir.examples.Fixtures.rawClient;
import static dev.gleipnir.examples.Fixtures.readExactly;
import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.channel.WriteBufferWaterMarks;
import dev.gleipnir.transport.nio.NioTransport;
import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class BackpressureTest {

  private static final int CHUNK = 16 * 1024;
  private static final int CHUNKS = 400;

  /** Sends {@code CHUNKS} chunks, pausing whenever the channel reports it is not writable. */
  private static final class BulkSender implements ChannelHandler {
    private final List<Boolean> writabilityChanges = new CopyOnWriteArrayList<>();
    private final AtomicReference<Channel> channel = new AtomicReference<>();
    private volatile int sent;

    @Override
    public void channelActive(final ChannelContext ctx) {
      channel.set(ctx.channel());
      pump(ctx);
      ctx.fireChannelActive();
    }

    @Override
    public void channelWritabilityChanged(final ChannelContext ctx) {
      writabilityChanges.add(ctx.channel().isWritable());
      pump(ctx);
      ctx.fireChannelWritabilityChanged();
    }

    private void pump(final ChannelContext ctx) {
      while (sent < CHUNKS && ctx.channel().isWritable()) {
        final Buffer chunk = ctx.alloc().buffer(CHUNK);
        chunk.writeBytes(new byte[CHUNK]);
        ctx.writeAndFlush(chunk);
        sent++;
      }
    }
  }

  @ParameterizedTest
  @MethodSource("dev.gleipnir.examples.Fixtures#transports")
  void a_slow_reader_eventually_receives_every_byte(final Supplier<Transport> factory)
      throws Exception {
    try (Transport transport = factory.get()) {
      final BulkSender sender = new BulkSender();
      final Server server =
          transport.bind(
              ANY_PORT, TransportConfig.defaults(), channel -> channel.pipeline().addLast(sender));

      try (Socket client = rawClient(server.localAddress())) {
        Thread.sleep(500);

        assertThat(readExactly(client, CHUNK * CHUNKS)).hasSize(CHUNK * CHUNKS);
      }
    }
  }

  @Test
  void event_loop_channel_flips_writability_at_the_watermarks() throws Exception {
    try (NioTransport transport = new NioTransport(1)) {
      final BulkSender sender = new BulkSender();
      final TransportConfig config =
          TransportConfig.builder()
              .waterMarks(new WriteBufferWaterMarks(32 * 1024, 128 * 1024))
              .build();
      final Server server =
          transport.bind(ANY_PORT, config, channel -> channel.pipeline().addLast(sender));

      try (Socket client = rawClient(server.localAddress())) {
        await(Duration.ofSeconds(5), () -> sender.writabilityChanges.contains(false));
        final int sentWhileBlocked = sender.sent;

        assertThat(sentWhileBlocked).isLessThan(CHUNKS);
        assertThat(sender.channel.get().isWritable()).isFalse();

        assertThat(readExactly(client, CHUNK * CHUNKS)).hasSize(CHUNK * CHUNKS);
        await(Duration.ofSeconds(5), () -> sender.writabilityChanges.size() >= 2);
        assertThat(sender.writabilityChanges.getFirst()).isFalse();
        assertThat(sender.writabilityChanges).contains(true);
        assertThat(sender.sent).isEqualTo(CHUNKS);
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
    }
  }
}
