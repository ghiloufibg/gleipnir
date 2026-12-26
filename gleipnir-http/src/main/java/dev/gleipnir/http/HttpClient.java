package dev.gleipnir.http;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Blocking HTTP/1.1 client over one persistent connection. Requests are sent one at a time; the
 * connection is reused until the server asks to close it.
 */
public final class HttpClient implements AutoCloseable {

  private static final Object CLOSED = new Object();

  private final Channel channel;
  private final BlockingQueue<Object> responses;
  private final Queue<String> sentMethods;
  private final String hostHeader;
  private final Duration timeout;
  private boolean closed;

  private HttpClient(
      final Channel channel,
      final BlockingQueue<Object> responses,
      final Queue<String> sentMethods,
      final String hostHeader,
      final Duration timeout) {
    this.channel = channel;
    this.responses = responses;
    this.sentMethods = sentMethods;
    this.hostHeader = hostHeader;
    this.timeout = timeout;
  }

  public static HttpClient connect(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return connect(init -> transport.connect(address, config, init), hostHeader(address));
  }

  /**
   * Connects with a custom connector, for example TLS: {@code init -> Tls.connect(transport,
   * context, address, config, init)}.
   */
  public static HttpClient connect(
      final Function<ChannelInitializer, Channel> connector, final String hostHeader) {
    final BlockingQueue<Object> responses = new LinkedBlockingQueue<>();
    final Queue<String> sentMethods = new ConcurrentLinkedQueue<>();
    final Channel channel =
        connector.apply(
            ch ->
                ch.pipeline()
                    .addLast(new HttpResponseDecoder(HttpLimits.defaults(), sentMethods))
                    .addLast(HttpEncoding.requestEncoder())
                    .addLast(new Collector(responses)));
    return new HttpClient(channel, responses, sentMethods, hostHeader, Duration.ofSeconds(30));
  }

  public Channel channel() {
    return channel;
  }

  /** Sends the request and waits for its response. A Host header is added if missing. */
  public synchronized HttpResponse send(final HttpRequest request) {
    if (closed || !channel.isActive()) {
      throw new GleipnirChannelException("connection is closed");
    }
    final HttpRequest outgoing =
        request.headers().contains("Host") ? request : request.withHeader("Host", hostHeader);
    sentMethods.add(outgoing.method());
    channel.writeAndFlush(outgoing);
    final Object result = await();
    if (result instanceof HttpResponse response) {
      if (response.headers().hasToken("Connection", "close") || !outgoing.keepAlive()) {
        closed = true;
        channel.close();
      }
      return response;
    }
    closed = true;
    if (result instanceof Throwable failure) {
      throw new GleipnirChannelException("request failed: " + failure.getMessage(), failure);
    }
    throw new GleipnirChannelException("connection closed before the response arrived");
  }

  public HttpResponse get(final String target) {
    return send(HttpRequest.get(target));
  }

  public HttpResponse post(final String target, final byte[] body) {
    return send(HttpRequest.post(target, body));
  }

  @Override
  public void close() {
    closed = true;
    channel.close();
  }

  private Object await() {
    try {
      final Object result = responses.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
      if (result == null) {
        closed = true;
        channel.close();
        throw new GleipnirTimeoutException("no response within " + timeout);
      }
      return result;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GleipnirChannelException("interrupted while waiting for the response", e);
    }
  }

  private static String hostHeader(final SocketAddress address) {
    return address instanceof InetSocketAddress inet
        ? inet.getHostString() + ":" + inet.getPort()
        : "localhost";
  }

  private static final class Collector implements ChannelHandler {
    private final BlockingQueue<Object> responses;

    Collector(final BlockingQueue<Object> responses) {
      this.responses = responses;
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      responses.add(msg);
    }

    @Override
    public void channelInactive(final ChannelContext ctx) {
      responses.add(CLOSED);
      ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      responses.add(cause);
      ctx.close();
    }
  }
}
