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

  /**
   * Opens a UDP socket bound to {@code local} (port 0 picks a free one) and returns once the
   * channel is active. Inbound datagrams reach the pipeline as {@link Datagram}s, and a {@link
   * Datagram} written to the channel is sent to its peer. The same channel serves as server and as
   * client.
   */
  Channel bindDatagram(SocketAddress local, TransportConfig config, ChannelInitializer initializer);

  /** Releases the transport threads. Servers and channels it created are closed. */
  @Override
  void close();
}
