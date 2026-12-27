package dev.gleipnir.core.channel;

import java.net.SocketAddress;

/** An I/O model that runs Gleipnir handlers: virtual threads or an NIO event loop. */
public interface Transport extends AutoCloseable {

  enum Kind {
    VIRTUAL_THREAD,
    EVENT_LOOP
  }

  Kind kind();

  Server bind(SocketAddress address, TransportConfig config, ChannelInitializer initializer);

  /** Connects and returns once the channel is active. */
  Channel connect(SocketAddress address, TransportConfig config, ChannelInitializer initializer);

  /** Releases the transport threads. Servers and channels it created are closed. */
  @Override
  void close();
}
