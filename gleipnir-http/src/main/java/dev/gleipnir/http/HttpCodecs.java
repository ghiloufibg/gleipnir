package dev.gleipnir.http;

import dev.gleipnir.core.channel.ChannelHandler;
import java.util.Queue;

/**
 * The HTTP codec handlers on their own, for protocols that start with an HTTP exchange and then
 * switch, such as WebSocket.
 */
public final class HttpCodecs {

  private HttpCodecs() {}

  /** Decodes {@link HttpRequest}s. When removed, undecoded bytes are passed on as buffers. */
  public static ChannelHandler requestDecoder(final HttpLimits limits) {
    return new HttpRequestDecoder(limits);
  }

  /**
   * Like {@link #requestDecoder(HttpLimits)} but stops parsing after a request with an {@code
   * Upgrade} header, so bytes of the next protocol sent right behind it are not misread as HTTP.
   */
  public static ChannelHandler upgradableRequestDecoder(final HttpLimits limits) {
    return new HttpRequestDecoder(limits, true);
  }

  /**
   * The handler that passes each decoded request to {@code handler} and writes the response, with
   * keep-alive and error handling as in {@link HttpServer}. Lets other servers put a handler of
   * their own in front of it.
   */
  public static ChannelHandler requestHandler(final HttpHandler handler) {
    return new HttpServer.ServerHandler(handler);
  }

  /** Encodes {@link HttpResponse}s. */
  public static ChannelHandler responseEncoder() {
    return HttpEncoding.responseEncoder();
  }

  /**
   * Decodes {@link HttpResponse}s, including {@code 101 Switching Protocols}.
   *
   * @param requestMethods methods of the requests sent and not yet answered, oldest first
   */
  public static ChannelHandler responseDecoder(
      final HttpLimits limits, final Queue<String> requestMethods) {
    return new HttpResponseDecoder(limits, requestMethods);
  }

  /** Encodes {@link HttpRequest}s. */
  public static ChannelHandler requestEncoder() {
    return HttpEncoding.requestEncoder();
  }
}
