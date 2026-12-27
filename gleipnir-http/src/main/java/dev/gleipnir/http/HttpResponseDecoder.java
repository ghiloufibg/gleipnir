package dev.gleipnir.http;

import java.util.Queue;

/**
 * Parses {@link HttpResponse}s on a client connection. {@code requestMethods} holds the method of
 * every request sent and not yet answered, in order, so that responses to HEAD requests are known
 * to have no body.
 */
final class HttpResponseDecoder extends HttpMessageDecoder {

  private final Queue<String> requestMethods;
  private int status;
  private String reason;
  private boolean headResponse;

  HttpResponseDecoder(final HttpLimits limits, final Queue<String> requestMethods) {
    super(limits);
    this.requestMethods = requestMethods;
  }

  @Override
  protected void onStartLine(final String line) {
    if (!line.startsWith("HTTP/1.") || line.length() < 12 || line.charAt(8) != ' ') {
      throw new HttpParseException(502, "malformed status line");
    }
    final String code = line.substring(9, 12);
    if (!code.chars().allMatch(Character::isDigit)) {
      throw new HttpParseException(502, "malformed status code");
    }
    status = Integer.parseInt(code);
    reason = line.length() > 13 ? line.substring(13) : "";
    final boolean finalResponse = status >= 200 || status == 101;
    headResponse = finalResponse && "HEAD".equals(requestMethods.peek());
    if (finalResponse) {
      requestMethods.poll();
    }
  }

  @Override
  protected boolean bodyForbidden() {
    return headResponse || status < 200 || status == 204 || status == 304;
  }

  @Override
  protected Framing defaultFraming() {
    return Framing.UNTIL_CLOSE;
  }

  @Override
  protected Object build(final String startLine, final HttpHeaders headers, final byte[] body) {
    if (status < 200 && status != 101) {
      return null;
    }
    if (status == 101) {
      suspend();
    }
    return new HttpResponse(status, reason, headers, body);
  }
}
