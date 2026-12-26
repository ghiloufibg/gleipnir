package dev.gleipnir.core.channel;

import dev.gleipnir.core.buffer.BufferAllocator;
import java.net.SocketAddress;
import java.util.concurrent.CompletableFuture;

/** One connection, identical on every transport. */
public interface Channel {

  ChannelPipeline pipeline();

  BufferAllocator alloc();

  ChannelExecutor executor();

  SocketAddress remoteAddress();

  SocketAddress localAddress();

  boolean isActive();

  /**
   * False while the outbound queue is above the high watermark, until it drains below the low one.
   * Always true on the virtual-thread transport, where writes block instead.
   */
  boolean isWritable();

  <T> T attr(AttributeKey<T> key);

  <T> void attr(AttributeKey<T> key, T value);

  /**
   * Sends {@code msg} through the outbound pipeline.
   *
   * @throws dev.gleipnir.core.GleipnirChannelException if the channel is closed
   */
  Channel write(Object msg);

  Channel flush();

  Channel writeAndFlush(Object msg);

  Channel close();

  /** Completes when the channel has become inactive. */
  CompletableFuture<Void> closeFuture();
}
