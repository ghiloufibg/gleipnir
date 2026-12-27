package dev.gleipnir.http;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The HTTP/1.1 message parser shared by requests and responses: start line, headers, and a body
 * framed by Content-Length, chunked transfer encoding, or the end of the connection.
 *
 * <p>The parser is deliberately strict, because lenient parsing is what enables request smuggling:
 * line endings must be CRLF, header names are tokens with no space before the colon, folded headers
 * and control characters are rejected, and a message that has both Content-Length and
 * Transfer-Encoding, or conflicting Content-Length values, is refused.
 */
abstract class HttpMessageDecoder extends ByteToMessageDecoder {

  /** How the end of a message body is found. */
  protected enum Framing {
    NONE,
    FIXED,
    CHUNKED,
    UNTIL_CLOSE
  }

  private enum State {
    START_LINE,
    HEADERS,
    FIXED_BODY,
    CHUNK_SIZE,
    CHUNK_DATA,
    TRAILERS,
    UNTIL_CLOSE
  }

  private static final int MAX_CHUNK_LINE = 1024;
  private static final String TOKEN_CHARS = "!#$%&'*+-.^_`|~";

  protected final HttpLimits limits;
  private final List<HttpHeaders.Header> headers = new ArrayList<>();
  private final ByteArrayOutputStream body = new ByteArrayOutputStream();
  private State state = State.START_LINE;
  private String startLine;
  private int headerBytes;
  private int trailerCount;
  private long remaining;
  private long bodyTotal;
  private boolean suspended;

  protected HttpMessageDecoder(final HttpLimits limits) {
    this.limits = limits;
  }

  /** Validates and remembers the start line. */
  protected abstract void onStartLine(String line);

  /** Validates the complete header block before any body is read. */
  protected void onHeaders(
      final ChannelContext ctx, final HttpHeaders headers, final Framing framing) {}

  /** True if the message cannot have a body whatever its headers say. */
  protected boolean bodyForbidden() {
    return false;
  }

  /** Framing used when neither Content-Length nor Transfer-Encoding is present. */
  protected abstract Framing defaultFraming();

  /** Creates the message, or returns null to drop it (interim responses). */
  protected abstract Object build(String startLine, HttpHeaders headers, byte[] body);

  /**
   * Stops parsing after the current message. Bytes that follow belong to another protocol and stay
   * in the buffer until the decoder is removed from the pipeline, which passes them on.
   */
  protected final void suspend() {
    suspended = true;
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    while (!suspended) {
      final boolean more =
          switch (state) {
            case START_LINE -> readStartLine(in);
            case HEADERS -> readHeader(ctx, in, out);
            case FIXED_BODY -> readFixedBody(in, out);
            case CHUNK_SIZE -> readChunkSize(in);
            case CHUNK_DATA -> readChunkData(in);
            case TRAILERS -> readTrailer(in, out);
            case UNTIL_CLOSE -> readUntilClose(in);
          };
      if (!more) {
        return;
      }
    }
  }

  @Override
  protected void endOfStream(final ChannelContext ctx, final List<Object> out) {
    if (state == State.UNTIL_CLOSE) {
      emit(out);
    }
  }

  private boolean readStartLine(final Buffer in) {
    final String line = readLine(in, limits.maxStartLine(), 414);
    if (line == null) {
      return false;
    }
    if (line.isEmpty()) {
      return true;
    }
    onStartLine(line);
    startLine = line;
    headers.clear();
    headerBytes = 0;
    state = State.HEADERS;
    return true;
  }

  private boolean readHeader(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    final String line = readLine(in, limits.maxHeaderBytes() - headerBytes, 431);
    if (line == null) {
      return false;
    }
    if (line.isEmpty()) {
      return headersComplete(ctx, out);
    }
    headerBytes += line.length() + 2;
    if (headerBytes > limits.maxHeaderBytes() || headers.size() >= limits.maxHeaderCount()) {
      throw new HttpParseException(431, "header section too large");
    }
    headers.add(parseHeader(line));
    return true;
  }

  private HttpHeaders.Header parseHeader(final String line) {
    final char first = line.charAt(0);
    if (first == ' ' || first == '\t') {
      throw new HttpParseException(400, "obsolete line folding is not accepted");
    }
    final int colon = line.indexOf(':');
    if (colon <= 0) {
      throw new HttpParseException(400, "malformed header line");
    }
    final String name = line.substring(0, colon);
    if (!isToken(name)) {
      throw new HttpParseException(400, "invalid header name");
    }
    return new HttpHeaders.Header(name, line.substring(colon + 1).strip());
  }

  private boolean headersComplete(final ChannelContext ctx, final List<Object> out) {
    final HttpHeaders parsed = new HttpHeaders(headers);
    final Framing framing = framingOf(parsed);
    onHeaders(ctx, parsed, framing);
    body.reset();
    bodyTotal = 0;
    switch (framing) {
      case NONE -> emit(out);
      case FIXED -> {
        if (remaining == 0) {
          emit(out);
        } else {
          state = State.FIXED_BODY;
        }
      }
      case CHUNKED -> state = State.CHUNK_SIZE;
      case UNTIL_CLOSE -> state = State.UNTIL_CLOSE;
    }
    return true;
  }

  private Framing framingOf(final HttpHeaders parsed) {
    final List<String> lengths = parsed.getAll("Content-Length");
    final List<String> encodings = parsed.getAll("Transfer-Encoding");
    if (!encodings.isEmpty() && !lengths.isEmpty()) {
      throw new HttpParseException(400, "both Content-Length and Transfer-Encoding");
    }
    if (bodyForbidden()) {
      return Framing.NONE;
    }
    if (!encodings.isEmpty()) {
      if (encodings.size() != 1 || !encodings.getFirst().equalsIgnoreCase("chunked")) {
        throw new HttpParseException(501, "unsupported Transfer-Encoding");
      }
      return Framing.CHUNKED;
    }
    if (!lengths.isEmpty()) {
      remaining = parseContentLength(lengths);
      return Framing.FIXED;
    }
    return defaultFraming();
  }

  private long parseContentLength(final List<String> values) {
    long length = -1;
    for (final String value : values) {
      final long parsed = parseDecimal(value.strip());
      if (length >= 0 && parsed != length) {
        throw new HttpParseException(400, "conflicting Content-Length values");
      }
      length = parsed;
    }
    if (length > limits.maxBodyBytes()) {
      throw new HttpParseException(413, "body of " + length + " bytes exceeds the limit");
    }
    return length;
  }

  private static long parseDecimal(final String text) {
    if (text.isEmpty() || text.length() > 18) {
      throw new HttpParseException(400, "invalid Content-Length");
    }
    long value = 0;
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c < '0' || c > '9') {
        throw new HttpParseException(400, "invalid Content-Length");
      }
      value = value * 10 + (c - '0');
    }
    return value;
  }

  private boolean readFixedBody(final Buffer in, final List<Object> out) {
    if (in.readableBytes() < remaining) {
      return false;
    }
    body.writeBytes(in.readBytes((int) remaining));
    emit(out);
    return true;
  }

  private boolean readChunkSize(final Buffer in) {
    final String line = readLine(in, MAX_CHUNK_LINE, 400);
    if (line == null) {
      return false;
    }
    final int extension = line.indexOf(';');
    final String hex = (extension < 0 ? line : line.substring(0, extension)).strip();
    final long size = parseHex(hex);
    if (size == 0) {
      trailerCount = 0;
      state = State.TRAILERS;
      return true;
    }
    if (bodyTotal + size > limits.maxBodyBytes()) {
      throw new HttpParseException(413, "chunked body exceeds the limit");
    }
    remaining = size;
    state = State.CHUNK_DATA;
    return true;
  }

  private static long parseHex(final String text) {
    if (text.isEmpty() || text.length() > 15) {
      throw new HttpParseException(400, "invalid chunk size");
    }
    long value = 0;
    for (int i = 0; i < text.length(); i++) {
      final int digit = Character.digit(text.charAt(i), 16);
      if (digit < 0) {
        throw new HttpParseException(400, "invalid chunk size");
      }
      value = value * 16 + digit;
    }
    return value;
  }

  private boolean readChunkData(final Buffer in) {
    if (in.readableBytes() < remaining + 2) {
      return false;
    }
    body.writeBytes(in.readBytes((int) remaining));
    if (in.readByte() != '\r' || in.readByte() != '\n') {
      throw new HttpParseException(400, "chunk data not followed by CRLF");
    }
    bodyTotal += remaining;
    state = State.CHUNK_SIZE;
    return true;
  }

  private boolean readTrailer(final Buffer in, final List<Object> out) {
    final String line = readLine(in, limits.maxHeaderBytes(), 431);
    if (line == null) {
      return false;
    }
    if (line.isEmpty()) {
      emit(out);
      return true;
    }
    if (++trailerCount > limits.maxHeaderCount()) {
      throw new HttpParseException(431, "too many trailer fields");
    }
    parseHeader(line);
    return true;
  }

  private boolean readUntilClose(final Buffer in) {
    final int available = in.readableBytes();
    if (available == 0) {
      return false;
    }
    bodyTotal += available;
    if (bodyTotal > limits.maxBodyBytes()) {
      throw new HttpParseException(413, "body exceeds the limit");
    }
    body.writeBytes(in.readBytes(available));
    return false;
  }

  private void emit(final List<Object> out) {
    final Object message = build(startLine, new HttpHeaders(headers), body.toByteArray());
    if (message != null) {
      out.add(message);
    }
    state = State.START_LINE;
    startLine = null;
    headers.clear();
    body.reset();
  }

  /**
   * Reads one CRLF-terminated line as ISO-8859-1 without the terminator, or returns null if the
   * line is not complete yet.
   */
  private static String readLine(final Buffer in, final int maxLength, final int overLimitStatus) {
    final int start = in.readerIndex();
    final int end = in.writerIndex();
    for (int i = start; i < end; i++) {
      final int b = in.getUnsignedByte(i);
      if (b == '\n') {
        if (i == start || in.getByte(i - 1) != '\r') {
          throw new HttpParseException(400, "bare LF line ending");
        }
        final int length = i - 1 - start;
        if (length > maxLength) {
          throw new HttpParseException(overLimitStatus, "line too long");
        }
        final String line = new String(in.readBytes(length), StandardCharsets.ISO_8859_1);
        in.skipBytes(2);
        return line;
      }
      if (b == '\r') {
        if (i + 1 < end && in.getByte(i + 1) != '\n') {
          throw new HttpParseException(400, "bare CR in line");
        }
      } else if ((b < 0x20 && b != '\t') || b == 0x7F) {
        throw new HttpParseException(400, "control character in line");
      }
    }
    if (end - start > maxLength + 1) {
      throw new HttpParseException(overLimitStatus, "line too long");
    }
    return null;
  }

  protected static boolean isToken(final String text) {
    if (text.isEmpty()) {
      return false;
    }
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      final boolean ok =
          (c >= 'a' && c <= 'z')
              || (c >= 'A' && c <= 'Z')
              || (c >= '0' && c <= '9')
              || TOKEN_CHARS.indexOf(c) >= 0;
      if (!ok) {
        return false;
      }
    }
    return true;
  }

  protected static String lower(final String text) {
    return text.toLowerCase(Locale.ROOT);
  }
}
