package dev.gleipnir.websocket;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpCodecs;
import dev.gleipnir.http.HttpHeaders;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** Opens WebSocket connections: an HTTP upgrade request, then frames in both directions. */
public final class WebSocketClient {

  private static final Duration HANDSHAKE_TIMEOUT = Duration.ofSeconds(10);

  private WebSocketClient() {}

  /** Connects over plain TCP and returns once the handshake has completed. */
  public static WebSocketSession connect(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final String path,
      final WebSocketListener listener) {
    final String host =
        address instanceof InetSocketAddress inet
            ? inet.getHostString() + ":" + inet.getPort()
            : "localhost";
    return connect(
        init -> transport.connect(address, config, init),
        host,
        path,
        WebSocketConfig.defaults(),
        listener);
  }

  /**
   * Connects with a custom connector, for example TLS: {@code init -> Tls.connect(transport,
   * context, address, config, init)}.
   */
  public static WebSocketSession connect(
      final Function<ChannelInitializer, Channel> connector,
      final String hostHeader,
      final String path,
      final WebSocketConfig config,
      final WebSocketListener listener) {
    final CompletableFuture<WebSocketSession> opened = new CompletableFuture<>();
    final Queue<String> methods = new ConcurrentLinkedQueue<>();
    final Channel channel =
        connector.apply(
            ch -> {
              final ChannelHandler decoder =
                  HttpCodecs.responseDecoder(HttpLimits.defaults(), methods);
              final ChannelHandler encoder = HttpCodecs.requestEncoder();
              ch.pipeline()
                  .addLast(decoder)
                  .addLast(encoder)
                  .addLast(
                      new ClientHandshake(
                          decoder, encoder, methods, hostHeader, path, config, listener, opened));
            });
    try {
      return opened.get(HANDSHAKE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (final ExecutionException e) {
      channel.close();
      throw e.getCause() instanceof RuntimeException failure
          ? failure
          : new GleipnirChannelException("WebSocket handshake failed", e.getCause());
    } catch (final TimeoutException e) {
      channel.close();
      throw new GleipnirTimeoutException("WebSocket handshake timed out", e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      channel.close();
      throw new GleipnirChannelException("interrupted during the WebSocket handshake", e);
    }
  }

  private static final class ClientHandshake implements ChannelHandler {
    private final ChannelHandler httpDecoder;
    private final ChannelHandler httpEncoder;
    private final Queue<String> methods;
    private final String hostHeader;
    private final String path;
    private final WebSocketConfig config;
    private final WebSocketListener listener;
    private final CompletableFuture<WebSocketSession> opened;
    private final String key = WebSocketHandshake.newKey();

    ClientHandshake(
        final ChannelHandler httpDecoder,
        final ChannelHandler httpEncoder,
        final Queue<String> methods,
        final String hostHeader,
        final String path,
        final WebSocketConfig config,
        final WebSocketListener listener,
        final CompletableFuture<WebSocketSession> opened) {
      this.httpDecoder = httpDecoder;
      this.httpEncoder = httpEncoder;
      this.methods = methods;
      this.hostHeader = hostHeader;
      this.path = path;
      this.config = config;
      this.listener = listener;
      this.opened = opened;
    }

    @Override
    public void channelActive(final ChannelContext ctx) {
      methods.add("GET");
      HttpHeaders headers =
          HttpHeaders.of(
              "Host", hostHeader,
              "Upgrade", "websocket",
              "Connection", "Upgrade",
              "Sec-WebSocket-Key", key,
              "Sec-WebSocket-Version", "13");
      if (config.compression()) {
        headers = headers.add("Sec-WebSocket-Extensions", PerMessageDeflate.clientOffer());
      }
      ctx.writeAndFlush(new HttpRequest("GET", path, "HTTP/1.1", headers, new byte[0]));
      ctx.fireChannelActive();
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      if (!(msg instanceof HttpResponse response)) {
        ctx.fireChannelRead(msg);
        return;
      }
      if (response.status() != 101) {
        fail(ctx, "server answered " + response.status() + " instead of 101");
        return;
      }
      if (!response.headers().hasToken("Upgrade", "websocket")
          || !response.headers().hasToken("Connection", "upgrade")
          || !WebSocketHandshake.acceptFor(key)
              .equals(response.headers().get("Sec-WebSocket-Accept"))) {
        fail(ctx, "invalid upgrade response");
        return;
      }
      final List<String> extensions = response.headers().getAll("Sec-WebSocket-Extensions");
      PerMessageDeflate compression = null;
      if (!extensions.isEmpty()) {
        if (!config.compression()) {
          fail(ctx, "server selected an extension that was not offered");
          return;
        }
        try {
          final PerMessageDeflate.Agreement agreement =
              PerMessageDeflate.acceptResponse(extensions);
          compression = new PerMessageDeflate(agreement, false, config.maxMessageBytes());
        } catch (final IllegalArgumentException e) {
          fail(ctx, e.getMessage());
          return;
        }
      }
      final WebSocketSession session =
          new WebSocketSession(ctx.channel(), null, config.closeTimeout(), compression);
      final WebSocketConnection connection =
          new WebSocketConnection(listener, session, config.maxMessageBytes(), compression);
      final var pipeline = ctx.channel().pipeline();
      pipeline
          .addAfter(
              this, new WebSocketFrameDecoder(false, config.maxMessageBytes(), compression != null))
          .addAfter(pipeline.get(WebSocketFrameDecoder.class), new WebSocketFrameEncoder(true))
          .addAfter(pipeline.get(WebSocketFrameEncoder.class), connection);
      pipeline.remove(httpDecoder);
      pipeline.remove(httpEncoder);
      pipeline.remove(this);
      opened.complete(session);
      connection.opened();
    }

    @Override
    public void channelInactive(final ChannelContext ctx) {
      opened.completeExceptionally(
          new GleipnirChannelException("connection closed during the WebSocket handshake"));
      ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      opened.completeExceptionally(cause);
      ctx.close();
    }

    private void fail(final ChannelContext ctx, final String reason) {
      opened.completeExceptionally(
          new GleipnirChannelException("WebSocket handshake failed: " + reason));
      ctx.close();
    }
  }
}
