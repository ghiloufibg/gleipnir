package dev.gleipnir.websocket;

import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpCodecs;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpHeaders;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpParseException;
import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.net.SocketAddress;

/**
 * Serves WebSocket connections. Every connection starts as HTTP; an upgrade request is checked
 * against RFC 6455 and offered to the {@link WebSocketAcceptor}, and any other request goes to the
 * fallback {@link HttpHandler}, so one port can serve both.
 */
public final class WebSocketServer {

  private WebSocketServer() {}

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final WebSocketAcceptor acceptor) {
    return start(transport, address, config, WebSocketConfig.defaults(), acceptor);
  }

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final WebSocketConfig webSocketConfig,
      final WebSocketAcceptor acceptor) {
    return transport.bind(
        address,
        config,
        initializer(
            acceptor,
            request -> HttpResponse.text(426, "WebSocket upgrade required"),
            webSocketConfig));
  }

  /** The pipeline setup, for use with {@code Tls.bind} or a custom {@code Transport.bind}. */
  public static ChannelInitializer initializer(
      final WebSocketAcceptor acceptor, final HttpHandler fallback, final WebSocketConfig config) {
    return channel -> {
      final ChannelHandler decoder = HttpCodecs.upgradableRequestDecoder(HttpLimits.defaults());
      final ChannelHandler encoder = HttpCodecs.responseEncoder();
      channel
          .pipeline()
          .addLast(decoder)
          .addLast(encoder)
          .addLast(new ServerHandshake(decoder, encoder, acceptor, fallback, config));
    };
  }

  private static final class ServerHandshake implements ChannelHandler {
    private final ChannelHandler httpDecoder;
    private final ChannelHandler httpEncoder;
    private final WebSocketAcceptor acceptor;
    private final HttpHandler fallback;
    private final WebSocketConfig config;

    ServerHandshake(
        final ChannelHandler httpDecoder,
        final ChannelHandler httpEncoder,
        final WebSocketAcceptor acceptor,
        final HttpHandler fallback,
        final WebSocketConfig config) {
      this.httpDecoder = httpDecoder;
      this.httpEncoder = httpEncoder;
      this.acceptor = acceptor;
      this.fallback = fallback;
      this.config = config;
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      if (!(msg instanceof HttpRequest request)) {
        ctx.fireChannelRead(msg);
        return;
      }
      if (!isUpgrade(request)) {
        final HttpResponse response = fallback.handle(request);
        ctx.writeAndFlush(response);
        if (!request.keepAlive()) {
          ctx.close();
        }
        return;
      }
      final HttpResponse rejection = validate(request);
      if (rejection != null) {
        reject(ctx, rejection);
        return;
      }
      final WebSocketListener listener = acceptor.accept(request);
      if (listener == null) {
        reject(ctx, HttpResponse.text(403, "connection refused"));
        return;
      }
      upgrade(ctx, request, listener);
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      if (cause instanceof HttpParseException parse && ctx.channel().isActive()) {
        reject(ctx, HttpResponse.text(parse.status(), parse.getMessage()));
      } else {
        ctx.fireExceptionCaught(cause);
      }
    }

    private void upgrade(
        final ChannelContext ctx, final HttpRequest request, final WebSocketListener listener) {
      final String accept =
          WebSocketHandshake.acceptFor(request.headers().get("Sec-WebSocket-Key"));
      final PerMessageDeflate.Agreement agreement =
          config.compression()
              ? PerMessageDeflate.negotiate(request.headers().getAll("Sec-WebSocket-Extensions"))
              : null;
      HttpHeaders headers =
          HttpHeaders.of(
              "Upgrade", "websocket", "Connection", "Upgrade", "Sec-WebSocket-Accept", accept);
      if (agreement != null) {
        headers = headers.add("Sec-WebSocket-Extensions", agreement.headerValue());
      }
      ctx.writeAndFlush(new HttpResponse(101, headers, new byte[0]));
      final PerMessageDeflate compression =
          agreement == null
              ? null
              : new PerMessageDeflate(agreement, true, config.maxMessageBytes());
      final WebSocketSession session =
          new WebSocketSession(ctx.channel(), request, config.closeTimeout(), compression);
      final WebSocketConnection connection =
          new WebSocketConnection(listener, session, config.maxMessageBytes(), compression);
      final var pipeline = ctx.channel().pipeline();
      pipeline
          .addAfter(
              this, new WebSocketFrameDecoder(true, config.maxMessageBytes(), compression != null))
          .addAfter(pipeline.get(WebSocketFrameDecoder.class), new WebSocketFrameEncoder(false))
          .addAfter(pipeline.get(WebSocketFrameEncoder.class), connection);
      pipeline.remove(httpDecoder);
      pipeline.remove(httpEncoder);
      pipeline.remove(this);
      connection.opened();
    }

    private static void reject(final ChannelContext ctx, final HttpResponse response) {
      final HttpResponse closing = response.withHeader("Connection", "close");
      ctx.writeAndFlush(closing);
      ctx.close();
    }

    private static boolean isUpgrade(final HttpRequest request) {
      return request.headers().hasToken("Upgrade", "websocket");
    }

    private static HttpResponse validate(final HttpRequest request) {
      if (!request.method().equals("GET") || !request.version().equals("HTTP/1.1")) {
        return HttpResponse.text(400, "WebSocket upgrade requires GET over HTTP/1.1");
      }
      if (!request.headers().hasToken("Connection", "upgrade")) {
        return HttpResponse.text(400, "missing Connection: Upgrade");
      }
      if (!"13".equals(request.headers().get("Sec-WebSocket-Version"))) {
        return HttpResponse.text(426, "unsupported WebSocket version")
            .withHeader("Sec-WebSocket-Version", "13");
      }
      if (!WebSocketHandshake.isValidKey(request.headers().get("Sec-WebSocket-Key"))) {
        return HttpResponse.text(400, "invalid Sec-WebSocket-Key");
      }
      return null;
    }
  }
}
