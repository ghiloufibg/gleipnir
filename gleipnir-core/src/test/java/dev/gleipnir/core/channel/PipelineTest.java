package dev.gleipnir.core.channel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.testing.EmbeddedChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class PipelineTest {

  private static ChannelHandler tagging(final String tag, final List<String> trace) {
    return new ChannelHandler() {
      @Override
      public void channelRead(final ChannelContext ctx, final Object msg) {
        trace.add("in:" + tag);
        ctx.fireChannelRead(msg);
      }

      @Override
      public void write(final ChannelContext ctx, final Object msg) {
        trace.add("out:" + tag);
        ctx.write(msg);
      }
    };
  }

  @Test
  void inbound_runs_head_to_tail_and_outbound_tail_to_head() {
    final List<String> trace = new ArrayList<>();
    final EmbeddedChannel channel =
        new EmbeddedChannel(tagging("a", trace), tagging("b", trace), tagging("c", trace));

    channel.writeInbound("x");
    channel.write(Buffer.heap(1));

    assertThat(trace).containsExactly("in:a", "in:b", "in:c", "out:c", "out:b", "out:a");
    assertThat(channel.readInbound()).isEqualTo("x");
    assertThat(channel.readOutbound()).isNotNull();
  }

  @Test
  void handlers_can_be_added_and_removed_at_runtime() {
    final List<String> trace = new ArrayList<>();
    final ChannelHandler a = tagging("a", trace);
    final ChannelHandler b = tagging("b", trace);
    final EmbeddedChannel channel = new EmbeddedChannel(a);

    channel.pipeline().addAfter(a, b);
    channel.writeInbound("one");
    channel.pipeline().remove(a);
    channel.writeInbound("two");
    channel.pipeline().addFirst(tagging("z", trace));
    channel.writeInbound("three");

    assertThat(trace).containsExactly("in:a", "in:b", "in:b", "in:z", "in:b");
  }

  @Test
  void adding_relative_to_an_unknown_handler_fails() {
    final EmbeddedChannel channel = new EmbeddedChannel();

    assertThatThrownBy(
            () -> channel.pipeline().addBefore(new ChannelHandler() {}, new ChannelHandler() {}))
        .isInstanceOf(GleipnirChannelException.class);
  }

  @Test
  void exception_in_a_handler_reaches_exception_caught_of_that_handler() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new ChannelHandler() {
              @Override
              public void channelRead(final ChannelContext ctx, final Object msg) {
                throw new IllegalStateException("boom");
              }
            });

    channel.writeInbound("x");

    assertThat(channel.exceptions()).singleElement().isInstanceOf(IllegalStateException.class);
  }

  @Test
  void unhandled_buffers_are_discarded_at_the_tail() {
    final Buffer buffer = Buffer.heap(1);
    final EmbeddedChannel channel = new EmbeddedChannel();
    channel.pipeline().remove(channel.pipeline().get(ChannelHandler.class));

    channel.writeInbound(buffer);

    assertThat(channel.inboundMessages()).isEmpty();
  }

  @Test
  void writing_a_non_buffer_without_an_encoder_fails() {
    final EmbeddedChannel channel = new EmbeddedChannel();

    assertThatThrownBy(() -> channel.write("text"))
        .isInstanceOf(GleipnirChannelException.class)
        .hasMessageContaining("encoder");
  }

  @Test
  void writing_to_a_closed_channel_fails() {
    final EmbeddedChannel channel = new EmbeddedChannel();
    channel.close();

    assertThat(channel.isActive()).isFalse();
    assertThat(channel.closeFuture()).isCompleted();
    assertThatThrownBy(() -> channel.write(Buffer.heap(1)))
        .isInstanceOf(GleipnirChannelException.class)
        .hasMessageContaining("closed");
  }

  @Test
  void attributes_are_typed_and_removable() {
    final AttributeKey<String> name = AttributeKey.of("name");
    final EmbeddedChannel channel = new EmbeddedChannel();

    channel.attr(name, "gleipnir");
    assertThat(channel.attr(name)).isEqualTo("gleipnir");
    channel.attr(name, null);

    assertThat(channel.attr(name)).isNull();
  }

  @Test
  void channel_inactive_is_delivered_once() {
    final List<String> trace = new ArrayList<>();
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new ChannelHandler() {
              @Override
              public void channelInactive(final ChannelContext ctx) {
                trace.add("inactive");
                ctx.fireChannelInactive();
              }
            });

    channel.disconnect().disconnect();

    assertThat(trace).containsExactly("inactive");
  }

  @Test
  void idle_state_handler_fires_after_the_timeout() throws Exception {
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new IdleStateHandler(Duration.ofMillis(50), Duration.ZERO, Duration.ZERO));

    Thread.sleep(200);

    assertThat(channel.userEvents()).contains(new IdleStateEvent(IdleState.READER_IDLE));
  }

  @Test
  void idle_state_handler_stays_quiet_while_traffic_flows() throws Exception {
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new IdleStateHandler(Duration.ofMillis(300), Duration.ZERO, Duration.ZERO));

    for (int i = 0; i < 6; i++) {
      Thread.sleep(100);
      channel.writeInbound("ping");
    }

    assertThat(channel.userEvents()).isEmpty();
  }

  @Test
  void idle_close_handler_closes_the_channel() throws Exception {
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new IdleStateHandler(Duration.ZERO, Duration.ZERO, Duration.ofMillis(50)),
            new IdleCloseHandler());

    Thread.sleep(250);

    assertThat(channel.isActive()).isFalse();
  }

  @Test
  void invalid_watermarks_are_rejected() {
    assertThatThrownBy(() -> new WriteBufferWaterMarks(10, 5))
        .isInstanceOf(GleipnirChannelException.class);
  }
}
