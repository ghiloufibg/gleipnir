package dev.gleipnir.http;

/**
 * Size limits that protect the server from oversized messages.
 *
 * @param maxStartLine longest request or status line, in bytes
 * @param maxHeaderBytes total size of all header lines
 * @param maxHeaderCount number of header fields
 * @param maxBodyBytes largest body, whether sized by Content-Length or chunked
 */
public record HttpLimits(
    int maxStartLine, int maxHeaderBytes, int maxHeaderCount, long maxBodyBytes) {

  public static HttpLimits defaults() {
    return new HttpLimits(8 * 1024, 16 * 1024, 100, 10L * 1024 * 1024);
  }

  public HttpLimits withMaxBodyBytes(final long value) {
    return new HttpLimits(maxStartLine, maxHeaderBytes, maxHeaderCount, value);
  }
}
