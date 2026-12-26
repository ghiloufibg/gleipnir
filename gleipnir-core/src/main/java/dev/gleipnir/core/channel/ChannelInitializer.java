package dev.gleipnir.core.channel;

/** Configures the pipeline of every new channel. */
@FunctionalInterface
public interface ChannelInitializer {

  void initChannel(Channel channel);
}
