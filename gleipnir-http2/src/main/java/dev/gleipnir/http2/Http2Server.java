package dev.gleipnir.http2;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpServer;
import java.net.SocketAddress;
import java.util.List;

/**
 * An HTTP/2 server for the same {@link HttpHandler} that serves HTTP/1.1. Each connection is
 * recognised by its first bytes: the HTTP/2 client preface selects HTTP/2 (cleartext with prior
 * knowledge, or after TLS with ALPN {@code h2}), anything else is served as HTTP/1.1, so one port
 * speaks both. The {@code Upgrade: h2c} mechanism is not supported.
 *
 * <p>Streams run concurrently: each request is handled on its own virtual thread. There is no
 * server push.
 */
public final class Http2Server {

  private Http2Server() {}

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final HttpHandler handler) {
    return start(transport, address, config, HttpLimits.defaults(), handler);
  }

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final HttpLimits limits,
      final HttpHandler handler) {
    return transport.bind(address, config, initializer(limits, handler));
  }

  /** The pipeline setup, for use with {@code Tls.bind} or a custom {@code Transport.bind}. */
  public static ChannelInitializer initializer(final HttpLimits limits, final HttpHandler handler) {
    return channel -> channel.pipeline().addLast(new ProtocolSelector(limits, handler, true));
  }

  /**
   * Like {@link #initializer}, but every connection must speak HTTP/2: anything else is answered
   * with GOAWAY and closed.
   */
  public static ChannelInitializer http2OnlyInitializer(
      final HttpLimits limits, final HttpHandler handler) {
    return channel -> channel.pipeline().addLast(new ProtocolSelector(limits, handler, false));
  }

  /** Looks at the first bytes of a connection and installs the matching protocol handlers. */
  private static final class ProtocolSelector extends ByteToMessageDecoder {
    private final HttpLimits limits;
    private final HttpHandler handler;
    private final boolean allowHttp1;

    ProtocolSelector(final HttpLimits limits, final HttpHandler handler, final boolean allowHttp1) {
      this.limits = limits;
      this.handler = handler;
      this.allowHttp1 = allowHttp1;
    }

    @Override
    protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
      final boolean preface = Http2FrameDecoder.looksLikePreface(in);
      if (preface && allowHttp1 && in.readableBytes() < Http2FrameDecoder.PREFACE.length) {
        return;
      }
      if (preface || !allowHttp1) {
        final var pipeline = ctx.channel().pipeline();
        pipeline
            .addAfter(this, new Http2FrameDecoder(16_384))
            .addAfter(pipeline.get(Http2FrameDecoder.class), new Http2FrameEncoder())
            .addAfter(pipeline.get(Http2FrameEncoder.class), new Http2Connection(handler, limits));
      } else {
        HttpServer.initializer(limits, handler).initChannel(ctx.channel());
      }
      ctx.channel().pipeline().remove(this);
    }
  }
}
