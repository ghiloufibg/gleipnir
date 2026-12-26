package dev.gleipnir.core.channel;

/** Closes the channel when an {@link IdleStateEvent} reaches it. */
public final class IdleCloseHandler implements ChannelHandler {

  @Override
  public void userEventTriggered(final ChannelContext ctx, final Object event) {
    if (event instanceof IdleStateEvent) {
      ctx.close();
    } else {
      ctx.fireUserEventTriggered(event);
    }
  }
}
