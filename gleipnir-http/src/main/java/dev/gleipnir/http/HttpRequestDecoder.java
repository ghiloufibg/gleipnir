package dev.gleipnir.http;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import java.nio.charset.StandardCharsets;

/** Parses {@link HttpRequest}s from the byte stream of a server connection. */
final class HttpRequestDecoder extends HttpMessageDecoder {

  private static final byte[] CONTINUE =
      "HTTP/1.1 100 Continue\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

  private final boolean stopAfterUpgrade;
  private String method;
  private String target;
  private String version;

  HttpRequestDecoder(final HttpLimits limits) {
    this(limits, false);
  }

  /**
   * @param stopAfterUpgrade stop parsing once a request carries an Upgrade header, leaving the
   *     following bytes for the protocol being switched to
   */
  HttpRequestDecoder(final HttpLimits limits, final boolean stopAfterUpgrade) {
    super(limits);
    this.stopAfterUpgrade = stopAfterUpgrade;
  }

  @Override
  protected void onStartLine(final String line) {
    final String[] parts = line.split(" ", -1);
    if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
      throw new HttpParseException(400, "malformed request line");
    }
    if (!isToken(parts[0])) {
      throw new HttpParseException(400, "invalid method");
    }
    final String requestTarget = parts[1];
    if (!(requestTarget.startsWith("/")
        || requestTarget.equals("*")
        || requestTarget.contains("://"))) {
      throw new HttpParseException(400, "invalid request target");
    }
    if (!parts[2].equals("HTTP/1.1") && !parts[2].equals("HTTP/1.0")) {
      throw new HttpParseException(
          parts[2].matches("HTTP/\\d\\.\\d") ? 505 : 400, "unsupported HTTP version");
    }
    method = parts[0];
    target = requestTarget;
    version = parts[2];
  }

  @Override
  protected void onHeaders(
      final ChannelContext ctx, final HttpHeaders headers, final Framing framing) {
    if (version.equals("HTTP/1.1") && headers.getAll("Host").size() != 1) {
      throw new HttpParseException(400, "HTTP/1.1 requires exactly one Host header");
    }
    final String expect = headers.get("Expect");
    if (expect != null) {
      if (!expect.equalsIgnoreCase("100-continue")) {
        throw new HttpParseException(417, "unsupported Expect value");
      }
      if (framing == Framing.FIXED || framing == Framing.CHUNKED) {
        final Buffer interim = ctx.alloc().buffer(CONTINUE.length);
        interim.writeBytes(CONTINUE);
        ctx.channel().writeAndFlush(interim);
      }
    }
  }

  @Override
  protected Framing defaultFraming() {
    return Framing.NONE;
  }

  @Override
  protected Object build(final String startLine, final HttpHeaders headers, final byte[] body) {
    if (stopAfterUpgrade && headers.contains("Upgrade")) {
      suspend();
    }
    return new HttpRequest(method, target, version, headers, body);
  }
}
