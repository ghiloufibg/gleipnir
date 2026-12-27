package dev.gleipnir.core.channel;

/**
 * A step in a channel pipeline. Inbound events travel from the head towards the tail, outbound
 * operations from the tail towards the head. Every method forwards by default, so a handler
 * overrides only what it cares about.
 *
 * <p>A message that a handler consumes without forwarding must be released if it is a pooled {@link
 * dev.gleipnir.core.buffer.Buffer}.
 */
public interface ChannelHandler {

  default void handlerAdded(final ChannelContext ctx) {}

  default void handlerRemoved(final ChannelContext ctx) {}

  default void channelActive(final ChannelContext ctx) {
    ctx.fireChannelActive();
  }

  default void channelInactive(final ChannelContext ctx) {
    ctx.fireChannelInactive();
  }

  default void channelRead(final ChannelContext ctx, final Object msg) {
    ctx.fireChannelRead(msg);
  }

  default void channelWritabilityChanged(final ChannelContext ctx) {
    ctx.fireChannelWritabilityChanged();
  }

  default void userEventTriggered(final ChannelContext ctx, final Object event) {
    ctx.fireUserEventTriggered(event);
  }

  default void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
    ctx.fireExceptionCaught(cause);
  }

  default void write(final ChannelContext ctx, final Object msg) {
    ctx.write(msg);
  }

  default void flush(final ChannelContext ctx) {
    ctx.flush();
  }

  default void close(final ChannelContext ctx) {
    ctx.close();
  }
}
