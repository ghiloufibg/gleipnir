package dev.gleipnir.tls;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTlsException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

/**
 * Starts TLS servers and clients on either transport with the same code. On the virtual-thread
 * transport the socket is upgraded to an {@code SSLSocket}; on the event-loop transport an {@link
 * SslHandler} is placed first in the pipeline. Handlers added by the initializer see plaintext
 * either way.
 */
public final class Tls {

  private Tls() {}

  public static Server bind(
      final Transport transport,
      final SSLContext context,
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    return bind(transport, context, TlsOptions.defaults(), address, config, initializer);
  }

  public static Server bind(
      final Transport transport,
      final SSLContext context,
      final TlsOptions options,
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    return switch (transport.kind()) {
      case VIRTUAL_THREAD ->
          transport.bind(address, withUpgrader(config, context, options), initializer);
      case EVENT_LOOP ->
          transport.bind(
              address,
              config,
              channel -> {
                channel
                    .pipeline()
                    .addLast(
                        new SslHandler(serverEngine(context, options), options.handshakeTimeout()));
                initializer.initChannel(channel);
              });
    };
  }

  public static Channel connect(
      final Transport transport,
      final SSLContext context,
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    return connect(transport, context, TlsOptions.defaults(), address, config, initializer);
  }

  /** Connects and returns once the TLS handshake has completed. */
  public static Channel connect(
      final Transport transport,
      final SSLContext context,
      final TlsOptions options,
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    return switch (transport.kind()) {
      case VIRTUAL_THREAD ->
          transport.connect(address, withUpgrader(config, context, options), initializer);
      case EVENT_LOOP ->
          connectEventLoop(transport, context, options, address, config, initializer);
    };
  }

  private static Channel connectEventLoop(
      final Transport transport,
      final SSLContext context,
      final TlsOptions options,
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final Channel channel =
        transport.connect(
            address,
            config,
            ch -> {
              ch.pipeline()
                  .addLast(
                      new SslHandler(
                          clientEngine(context, options, address), options.handshakeTimeout()));
              initializer.initChannel(ch);
            });
    final SslHandler handler = channel.pipeline().get(SslHandler.class);
    try {
      handler
          .handshakeFuture()
          .get(options.handshakeTimeout().toMillis() + 1000, TimeUnit.MILLISECONDS);
    } catch (final ExecutionException e) {
      channel.close();
      throw e.getCause() instanceof GleipnirTlsException tls
          ? tls
          : new GleipnirTlsException("TLS handshake failed", e.getCause());
    } catch (final TimeoutException e) {
      channel.close();
      throw new GleipnirTlsException("TLS handshake timed out", e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      channel.close();
      throw new GleipnirChannelException("interrupted during TLS handshake", e);
    }
    return channel;
  }

  private static TransportConfig withUpgrader(
      final TransportConfig config, final SSLContext context, final TlsOptions options) {
    return config.toBuilder().socketUpgrader(new SslSocketUpgrader(context, options)).build();
  }

  private static SSLEngine serverEngine(final SSLContext context, final TlsOptions options) {
    final SSLEngine engine = context.createSSLEngine();
    engine.setUseClientMode(false);
    final SSLParameters parameters = engine.getSSLParameters();
    parameters.setNeedClientAuth(options.requireClientAuth());
    if (!options.applicationProtocols().isEmpty()) {
      parameters.setApplicationProtocols(options.applicationProtocols().toArray(String[]::new));
    }
    engine.setSSLParameters(parameters);
    return engine;
  }

  private static SSLEngine clientEngine(
      final SSLContext context, final TlsOptions options, final SocketAddress address) {
    final String host = address instanceof InetSocketAddress inet ? inet.getHostString() : null;
    final int port = address instanceof InetSocketAddress inet ? inet.getPort() : -1;
    final SSLEngine engine =
        host == null ? context.createSSLEngine() : context.createSSLEngine(host, port);
    engine.setUseClientMode(true);
    final SSLParameters parameters = engine.getSSLParameters();
    if (options.verifyHostname()) {
      parameters.setEndpointIdentificationAlgorithm("HTTPS");
    }
    if (!options.applicationProtocols().isEmpty()) {
      parameters.setApplicationProtocols(options.applicationProtocols().toArray(String[]::new));
    }
    engine.setSSLParameters(parameters);
    return engine;
  }
}
