package dev.gleipnir.tls;

import dev.gleipnir.core.GleipnirTlsException;
import dev.gleipnir.core.channel.SocketUpgrader;
import java.io.IOException;
import java.net.Socket;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * TLS for the virtual-thread transport: the accepted or connected socket is wrapped in an {@link
 * SSLSocket} and handshaken before the channel exists, so blocking reads and writes simply go
 * through TLS.
 */
public final class SslSocketUpgrader implements SocketUpgrader {

  private final SSLContext context;
  private final TlsOptions options;

  public SslSocketUpgrader(final SSLContext context, final TlsOptions options) {
    this.context = context;
    this.options = options;
  }

  @Override
  public Socket upgrade(
      final Socket socket, final boolean clientMode, final String peerHost, final int peerPort) {
    try {
      final SSLSocket secure =
          (SSLSocket) context.getSocketFactory().createSocket(socket, peerHost, peerPort, true);
      secure.setUseClientMode(clientMode);
      if (clientMode) {
        final SSLParameters parameters = secure.getSSLParameters();
        if (options.verifyHostname()) {
          parameters.setEndpointIdentificationAlgorithm("HTTPS");
        }
        secure.setSSLParameters(parameters);
      } else {
        secure.setNeedClientAuth(options.requireClientAuth());
      }
      secure.setSoTimeout((int) options.handshakeTimeout().toMillis());
      secure.startHandshake();
      secure.setSoTimeout(0);
      return secure;
    } catch (final IOException e) {
      closeQuietly(socket);
      throw new GleipnirTlsException("TLS handshake failed: " + e.getMessage(), e);
    }
  }

  private static void closeQuietly(final Socket socket) {
    try {
      socket.close();
    } catch (final IOException e) {
      System.getLogger(SslSocketUpgrader.class.getName())
          .log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
  }
}
