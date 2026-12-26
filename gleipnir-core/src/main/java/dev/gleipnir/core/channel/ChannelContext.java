package dev.gleipnir.core.channel;

import dev.gleipnir.core.buffer.BufferAllocator;

/** The link between a handler and its neighbours in the pipeline. */
public interface ChannelContext {

  Channel channel();

  ChannelHandler handler();

  default BufferAllocator alloc() {
    return channel().alloc();
  }

  ChannelContext fireChannelActive();

  ChannelContext fireChannelInactive();

  ChannelContext fireChannelRead(Object msg);

  ChannelContext fireChannelWritabilityChanged();

  ChannelContext fireUserEventTriggered(Object event);

  ChannelContext fireExceptionCaught(Throwable cause);

  /** Passes {@code msg} to the previous outbound handler. */
  ChannelContext write(Object msg);

  ChannelContext flush();

  default ChannelContext writeAndFlush(final Object msg) {
    write(msg);
    return flush();
  }

  ChannelContext close();
}
