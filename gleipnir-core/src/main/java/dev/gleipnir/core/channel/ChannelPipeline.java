package dev.gleipnir.core.channel;

/** The ordered handler chain of a channel. */
public interface ChannelPipeline {

  ChannelPipeline addFirst(ChannelHandler handler);

  ChannelPipeline addLast(ChannelHandler handler);

  ChannelPipeline addBefore(ChannelHandler existing, ChannelHandler handler);

  ChannelPipeline addAfter(ChannelHandler existing, ChannelHandler handler);

  /** Removes the handler and calls its {@code handlerRemoved}; unknown handlers are ignored. */
  ChannelPipeline remove(ChannelHandler handler);

  /** The first handler of the given type, or null. */
  <T extends ChannelHandler> T get(Class<T> type);
}
