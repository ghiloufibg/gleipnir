package dev.gleipnir.http;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.net.SocketAddress;

/**
 * HTTP/1.1 server: keep-alive, pipelining, chunked bodies and strict parsing. Requests on one
 * connection are answered in order, one at a time.
 */
public final class HttpServer {

  private static final System.Logger LOG = System.getLogger(HttpServer.class.getName());

  private HttpServer() {}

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
    return channel ->
        channel
            .pipeline()
            .addLast(new HttpRequestDecoder(limits))
            .addLast(HttpEncoding.responseEncoder())
            .addLast(new ServerHandler(handler));
  }

  private static final class ServerHandler implements ChannelHandler {
    private final HttpHandler handler;

    ServerHandler(final HttpHandler handler) {
      this.handler = handler;
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      if (!(msg instanceof HttpRequest request)) {
        ctx.fireChannelRead(msg);
        return;
      }
      HttpResponse response;
      try {
        response = handler.handle(request);
      } catch (final RuntimeException e) {
        LOG.log(System.Logger.Level.WARNING, "handler failed for " + request, e);
        response = HttpResponse.text(500, "internal server error");
      }
      boolean keepAlive =
          request.keepAlive() && !response.headers().hasToken("Connection", "close");
      response = prepare(request, response, keepAlive);
      try {
        ctx.writeAndFlush(response);
      } catch (final GleipnirCodecException e) {
        LOG.log(System.Logger.Level.WARNING, "invalid response for " + request, e);
        ctx.writeAndFlush(
            HttpEncoding.encodeSimple(ctx.alloc(), 500, "internal server error", true));
        keepAlive = false;
      }
      if (!keepAlive) {
        ctx.close();
      }
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      if (cause instanceof HttpParseException parse) {
        final Buffer error =
            HttpEncoding.encodeSimple(ctx.alloc(), parse.status(), parse.getMessage(), true);
        final Channel channel = ctx.channel();
        if (channel.isActive()) {
          ctx.writeAndFlush(error);
        } else {
          error.release();
        }
        ctx.close();
      } else {
        ctx.fireExceptionCaught(cause);
      }
    }

    @Override
    public void userEventTriggered(final ChannelContext ctx, final Object event) {
      if (event == ShutdownEvent.INSTANCE) {
        ctx.close();
      } else {
        ctx.fireUserEventTriggered(event);
      }
    }

    private static HttpResponse prepare(
        final HttpRequest request, final HttpResponse response, final boolean keepAlive) {
      HttpResponse prepared = response;
      if (!keepAlive) {
        prepared = prepared.withHeader("Connection", "close");
      } else if (request.version().equals("HTTP/1.0")) {
        prepared = prepared.withHeader("Connection", "keep-alive");
      }
      return request.method().equals("HEAD") ? prepared.forHead() : prepared;
    }
  }
}
