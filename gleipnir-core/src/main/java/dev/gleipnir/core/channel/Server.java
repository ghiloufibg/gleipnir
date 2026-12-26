package dev.gleipnir.core.channel;

import java.net.SocketAddress;
import java.time.Duration;

/** A bound listener and its connections. */
public interface Server extends AutoCloseable {

  SocketAddress localAddress();

  int activeConnections();

  /** Connections closed immediately because {@code maxConnections} was reached. */
  long rejectedConnections();

  /**
   * Stops accepting, sends {@link ShutdownEvent} to open channels, waits up to {@code drainTimeout}
   * for them to close, then closes the remaining ones.
   */
  void shutdown(Duration drainTimeout);

  /** Shuts down without waiting for connections to drain. */
  @Override
  void close();
}
