package dev.gleipnir.http2;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import dev.gleipnir.http.HttpCodecs;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpHeaders;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.net.SocketAddress;
import java.util.Base64;
import java.util.List;

/**
 * An HTTP/2 server for the same {@link HttpHandler} that serves HTTP/1.1. Each connection is
 * recognised by its first bytes: the HTTP/2 client preface selects HTTP/2 (cleartext with prior
 * knowledge, or after TLS with ALPN {@code h2}), anything else is served as HTTP/1.1, so one port
 * speaks both. An HTTP/1.1 request with {@code Upgrade: h2c} switches the connection to HTTP/2 and
 * is answered on stream 1 (RFC 7540 section 3.2, which RFC 9113 deprecated but clients still use).
 *
 * <p>Streams run concurrently: each request is handled on its own virtual thread. Server push is
 * off unless a {@link PushPolicy} is given.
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
    return start(transport, address, config, limits, handler, PushPolicy.none());
  }

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final HttpLimits limits,
      final HttpHandler handler,
      final PushPolicy pushPolicy) {
    return transport.bind(address, config, initializer(limits, handler, pushPolicy));
  }

  /** The pipeline setup, for use with {@code Tls.bind} or a custom {@code Transport.bind}. */
  public static ChannelInitializer initializer(final HttpLimits limits, final HttpHandler handler) {
    return initializer(limits, handler, PushPolicy.none());
  }

  /** Like {@link #initializer(HttpLimits, HttpHandler)}, pushing resources chosen by a policy. */
  public static ChannelInitializer initializer(
      final HttpLimits limits, final HttpHandler handler, final PushPolicy pushPolicy) {
    return channel ->
        channel.pipeline().addLast(new ProtocolSelector(limits, handler, pushPolicy, true));
  }

  /**
   * Like {@link #initializer}, but every connection must speak HTTP/2: anything else is answered
   * with GOAWAY and closed.
   */
  public static ChannelInitializer http2OnlyInitializer(
      final HttpLimits limits, final HttpHandler handler) {
    return channel ->
        channel.pipeline().addLast(new ProtocolSelector(limits, handler, PushPolicy.none(), false));
  }

  /** Looks at the first bytes of a connection and installs the matching protocol handlers. */
  private static final class ProtocolSelector extends ByteToMessageDecoder {
    private final HttpLimits limits;
    private final HttpHandler handler;
    private final PushPolicy pushPolicy;
    private final boolean allowHttp1;

    ProtocolSelector(
        final HttpLimits limits,
        final HttpHandler handler,
        final PushPolicy pushPolicy,
        final boolean allowHttp1) {
      this.limits = limits;
      this.handler = handler;
      this.pushPolicy = pushPolicy;
      this.allowHttp1 = allowHttp1;
    }

    @Override
    protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
      final boolean preface = Http2FrameDecoder.looksLikePreface(in);
      if (preface && allowHttp1 && in.readableBytes() < Http2FrameDecoder.PREFACE.length) {
        return;
      }
      final var pipeline = ctx.channel().pipeline();
      if (preface || !allowHttp1) {
        pipeline
            .addAfter(this, new Http2FrameDecoder(16_384))
            .addAfter(pipeline.get(Http2FrameDecoder.class), new Http2FrameEncoder())
            .addAfter(
                pipeline.get(Http2FrameEncoder.class),
                new Http2Connection(handler, limits, pushPolicy, null));
      } else {
        final ChannelHandler decoder = HttpCodecs.requestDecoder(limits);
        final ChannelHandler encoder = HttpCodecs.responseEncoder();
        final ChannelHandler server = HttpCodecs.requestHandler(handler);
        pipeline
            .addLast(decoder)
            .addLast(encoder)
            .addLast(new H2cUpgrade(decoder, encoder, server, limits, handler, pushPolicy))
            .addLast(server);
      }
      pipeline.remove(this);
    }
  }

  /**
   * Sits in front of the HTTP/1.1 handler. A request that asks for {@code h2c} is answered with 101
   * and the connection is rebuilt as HTTP/2; everything else goes on to the HTTP/1.1 handler.
   */
  private static final class H2cUpgrade implements ChannelHandler {
    private final ChannelHandler decoder;
    private final ChannelHandler encoder;
    private final ChannelHandler server;
    private final HttpLimits limits;
    private final HttpHandler handler;
    private final PushPolicy pushPolicy;

    H2cUpgrade(
        final ChannelHandler decoder,
        final ChannelHandler encoder,
        final ChannelHandler server,
        final HttpLimits limits,
        final HttpHandler handler,
        final PushPolicy pushPolicy) {
      this.decoder = decoder;
      this.encoder = encoder;
      this.server = server;
      this.limits = limits;
      this.handler = handler;
      this.pushPolicy = pushPolicy;
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      if (!(msg instanceof HttpRequest request)) {
        ctx.fireChannelRead(msg);
        return;
      }
      final byte[] settings = upgradeSettings(request);
      if (settings == null) {
        ctx.fireChannelRead(msg);
        return;
      }
      ctx.writeAndFlush(
          new HttpResponse(
              101, HttpHeaders.of("Connection", "Upgrade", "Upgrade", "h2c"), new byte[0]));
      final var pipeline = ctx.channel().pipeline();
      pipeline
          .addAfter(this, new Http2FrameDecoder(16_384))
          .addAfter(pipeline.get(Http2FrameDecoder.class), new Http2FrameEncoder())
          .addAfter(
              pipeline.get(Http2FrameEncoder.class),
              new Http2Connection(
                  handler, limits, pushPolicy, new Http2Connection.Upgrade(request, settings)));
      pipeline.remove(decoder);
      pipeline.remove(encoder);
      pipeline.remove(server);
      pipeline.remove(this);
    }

    /**
     * The decoded {@code HTTP2-Settings} of a valid upgrade request, or null if the request does
     * not ask for h2c or the header is missing, repeated or malformed.
     */
    private static byte[] upgradeSettings(final HttpRequest request) {
      final HttpHeaders headers = request.headers();
      if (!request.version().equals("HTTP/1.1")
          || !headers.hasToken("Upgrade", "h2c")
          || !headers.hasToken("Connection", "upgrade")
          || !headers.hasToken("Connection", "http2-settings")) {
        return null;
      }
      final List<String> values = headers.getAll("HTTP2-Settings");
      if (values.size() != 1) {
        return null;
      }
      try {
        final byte[] settings = Base64.getUrlDecoder().decode(values.get(0).trim());
        return settings.length % 6 == 0 ? settings : null;
      } catch (final IllegalArgumentException e) {
        return null;
      }
    }
  }
}
