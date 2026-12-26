package dev.gleipnir.core.channel;

import java.net.Socket;

/** Wraps a freshly connected socket, for example with TLS. Used by the virtual-thread transport. */
public interface SocketUpgrader {

  /**
   * @throws dev.gleipnir.core.GleipnirException if the upgrade fails; the socket is then closed
   */
  Socket upgrade(Socket socket, boolean clientMode, String peerHost, int peerPort);
}
