package dev.gleipnir.http;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * An HTTP request with its body fully read. {@code version} is "HTTP/1.0" or "HTTP/1.1".
 *
 * @param target the request target exactly as received, for example {@code /a/b?x=1}
 */
public record HttpRequest(
    String method, String target, String version, HttpHeaders headers, byte[] body) {

  public HttpRequest {
    body = body == null ? new byte[0] : body;
  }

  /** A bodiless HTTP/1.1 request, for clients. */
  public static HttpRequest get(final String target) {
    return new HttpRequest("GET", target, "HTTP/1.1", HttpHeaders.empty(), new byte[0]);
  }

  /** An HTTP/1.1 request with a body, for clients. */
  public static HttpRequest post(final String target, final byte[] body) {
    return new HttpRequest("POST", target, "HTTP/1.1", HttpHeaders.empty(), body);
  }

  public HttpRequest withHeader(final String name, final String value) {
    return new HttpRequest(method, target, version, headers.set(name, value), body);
  }

  /** The target without its query string. */
  public String path() {
    final int query = target.indexOf('?');
    return query < 0 ? target : target.substring(0, query);
  }

  /** The query string without the leading '?', or null. */
  public String query() {
    final int query = target.indexOf('?');
    return query < 0 ? null : target.substring(query + 1);
  }

  public String bodyAsString() {
    return new String(body, StandardCharsets.UTF_8);
  }

  /** Whether the connection should stay open after the response. */
  public boolean keepAlive() {
    if (headers.hasToken("Connection", "close")) {
      return false;
    }
    return version.equals("HTTP/1.1") || headers.hasToken("Connection", "keep-alive");
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof HttpRequest that
        && method.equals(that.method)
        && target.equals(that.target)
        && version.equals(that.version)
        && headers.equals(that.headers)
        && Arrays.equals(body, that.body);
  }

  @Override
  public int hashCode() {
    return Objects.hash(method, target, version, headers) * 31 + Arrays.hashCode(body);
  }

  @Override
  public String toString() {
    return method + " " + target + " " + version + " (" + body.length + " body bytes)";
  }
}
