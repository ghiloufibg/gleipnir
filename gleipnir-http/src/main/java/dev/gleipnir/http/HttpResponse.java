package dev.gleipnir.http;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * An HTTP response with its body fully read. A response carrying {@code Transfer-Encoding: chunked}
 * is sent in chunks; otherwise {@code Content-Length} is added automatically.
 */
public record HttpResponse(int status, String reason, HttpHeaders headers, byte[] body) {

  public HttpResponse {
    body = body == null ? new byte[0] : body;
    reason = reason == null ? HttpStatus.reasonPhrase(status) : reason;
  }

  public HttpResponse(final int status, final HttpHeaders headers, final byte[] body) {
    this(status, null, headers, body);
  }

  public static HttpResponse status(final int status) {
    return new HttpResponse(status, HttpHeaders.empty(), new byte[0]);
  }

  public static HttpResponse ok(final byte[] body, final String contentType) {
    return new HttpResponse(200, HttpHeaders.of("Content-Type", contentType), body);
  }

  public static HttpResponse text(final int status, final String text) {
    return new HttpResponse(
        status,
        HttpHeaders.of("Content-Type", "text/plain; charset=utf-8"),
        text.getBytes(StandardCharsets.UTF_8));
  }

  public HttpResponse withHeader(final String name, final String value) {
    return new HttpResponse(status, reason, headers.set(name, value), body);
  }

  public HttpResponse chunked() {
    return withHeader("Transfer-Encoding", "chunked");
  }

  /** The same response without its body, keeping the length it would have had (for HEAD). */
  HttpResponse forHead() {
    final String length = headers.contains("Content-Length") ? headers.get("Content-Length") : null;
    final boolean chunked = headers.hasToken("Transfer-Encoding", "chunked");
    final HttpHeaders adjusted =
        chunked || length != null
            ? headers
            : headers.set("Content-Length", Integer.toString(body.length));
    return new HttpResponse(status, reason, adjusted, new byte[0]);
  }

  public String bodyAsString() {
    return new String(body, StandardCharsets.UTF_8);
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof HttpResponse that
        && status == that.status
        && reason.equals(that.reason)
        && headers.equals(that.headers)
        && Arrays.equals(body, that.body);
  }

  @Override
  public int hashCode() {
    return Objects.hash(status, reason, headers) * 31 + Arrays.hashCode(body);
  }

  @Override
  public String toString() {
    return status + " " + reason + " (" + body.length + " body bytes)";
  }
}
