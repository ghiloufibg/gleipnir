package dev.gleipnir.http;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.BufferAllocator;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/** Serializes HTTP messages. Header text is validated so values cannot split a message. */
final class HttpEncoding {

  private static final int CHUNK_SIZE = 8192;
  private static final byte[] CRLF = {'\r', '\n'};

  private HttpEncoding() {}

  /** Outbound handler turning {@link HttpResponse} into bytes. */
  static ChannelHandler responseEncoder() {
    return new ChannelHandler() {
      @Override
      public void write(final ChannelContext ctx, final Object msg) {
        ctx.write(msg instanceof HttpResponse response ? encode(ctx.alloc(), response) : msg);
      }
    };
  }

  /** Outbound handler turning {@link HttpRequest} into bytes. */
  static ChannelHandler requestEncoder() {
    return new ChannelHandler() {
      @Override
      public void write(final ChannelContext ctx, final Object msg) {
        ctx.write(msg instanceof HttpRequest request ? encode(ctx.alloc(), request) : msg);
      }
    };
  }

  static Buffer encode(final BufferAllocator allocator, final HttpResponse response) {
    final boolean noBody =
        response.status() < 200 || response.status() == 204 || response.status() == 304;
    final boolean chunked = !noBody && response.headers().hasToken("Transfer-Encoding", "chunked");
    HttpHeaders headers = response.headers();
    if (!noBody && !chunked && !headers.contains("Content-Length")) {
      headers = headers.add("Content-Length", Integer.toString(response.body().length));
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream(256 + response.body().length);
    final String reason = response.reason();
    requireSingleLine(reason, "reason phrase");
    writeAscii(out, "HTTP/1.1 " + response.status() + " " + reason + "\r\n");
    writeHeaders(out, headers);
    if (!noBody) {
      writeBody(out, response.body(), chunked);
    }
    return copy(allocator, out);
  }

  static Buffer encode(final BufferAllocator allocator, final HttpRequest request) {
    requireSingleLine(request.method(), "method");
    requireSingleLine(request.target(), "target");
    if (request.target().indexOf(' ') >= 0 || request.method().indexOf(' ') >= 0) {
      throw new GleipnirCodecException("method and target must not contain spaces");
    }
    final boolean chunked = request.headers().hasToken("Transfer-Encoding", "chunked");
    HttpHeaders headers = request.headers();
    final boolean mayHaveBody =
        request.body().length > 0
            || request.method().equals("POST")
            || request.method().equals("PUT");
    if (!chunked && mayHaveBody && !headers.contains("Content-Length")) {
      headers = headers.add("Content-Length", Integer.toString(request.body().length));
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream(256 + request.body().length);
    writeAscii(out, request.method() + " " + request.target() + " " + request.version() + "\r\n");
    writeHeaders(out, headers);
    writeBody(out, request.body(), chunked);
    return copy(allocator, out);
  }

  static Buffer encodeSimple(
      final BufferAllocator allocator, final int status, final String text, final boolean close) {
    final byte[] body = text.getBytes(StandardCharsets.UTF_8);
    HttpHeaders headers =
        HttpHeaders.of(
            "Content-Type", "text/plain; charset=utf-8", "Content-Length", "" + body.length);
    if (close) {
      headers = headers.add("Connection", "close");
    }
    return encode(allocator, new HttpResponse(status, headers, body));
  }

  private static void writeHeaders(final ByteArrayOutputStream out, final HttpHeaders headers) {
    for (final HttpHeaders.Header header : headers.entries()) {
      requireToken(header.name());
      requireSingleLine(header.value(), "header value of " + header.name());
      writeAscii(out, header.name() + ": " + header.value() + "\r\n");
    }
    out.writeBytes(CRLF);
  }

  private static void writeBody(
      final ByteArrayOutputStream out, final byte[] body, final boolean chunked) {
    if (!chunked) {
      out.writeBytes(body);
      return;
    }
    for (int offset = 0; offset < body.length; offset += CHUNK_SIZE) {
      final int length = Math.min(CHUNK_SIZE, body.length - offset);
      writeAscii(out, Integer.toHexString(length) + "\r\n");
      out.write(body, offset, length);
      out.writeBytes(CRLF);
    }
    writeAscii(out, "0\r\n\r\n");
  }

  private static Buffer copy(final BufferAllocator allocator, final ByteArrayOutputStream out) {
    final byte[] bytes = out.toByteArray();
    final Buffer buffer = allocator.buffer(bytes.length);
    buffer.writeBytes(bytes);
    return buffer;
  }

  private static void writeAscii(final ByteArrayOutputStream out, final String text) {
    out.writeBytes(text.getBytes(StandardCharsets.ISO_8859_1));
  }

  private static void requireToken(final String name) {
    if (!HttpMessageDecoder.isToken(name)) {
      throw new GleipnirCodecException("invalid header name: " + name);
    }
  }

  private static void requireSingleLine(final String text, final String what) {
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '\r' || c == '\n' || c == 0 || c > 0xFF) {
        throw new GleipnirCodecException("illegal character in " + what);
      }
    }
  }
}
