package dev.gleipnir.websocket;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * The {@code permessage-deflate} extension of RFC 7692: negotiation of the extension header and the
 * per-connection compressor and decompressor.
 *
 * <p>The JDK deflater always uses a 32 KiB window. When an offer demands a smaller window for our
 * output ({@code server_max_window_bits} below 15) the server compresses with {@link
 * SmallWindowDeflater} instead. The inflater accepts any window up to 32 KiB, so the peer's own
 * window setting never matters.
 */
final class PerMessageDeflate {

  static final String NAME = "permessage-deflate";

  private static final byte[] TAIL = {0, 0, (byte) 0xFF, (byte) 0xFF};
  private static final Set<String> KNOWN_PARAMETERS =
      Set.of(
          "server_no_context_takeover",
          "client_no_context_takeover",
          "server_max_window_bits",
          "client_max_window_bits");

  /**
   * The outcome of a negotiation, from the point of view of the server: "server" and "client" name
   * the sender of the compressed messages.
   */
  record Agreement(
      boolean serverNoContextTakeover, boolean clientNoContextTakeover, int serverMaxWindowBits) {

    Agreement(final boolean serverNoContextTakeover, final boolean clientNoContextTakeover) {
      this(serverNoContextTakeover, clientNoContextTakeover, 15);
    }

    /** The value of the {@code Sec-WebSocket-Extensions} response header. */
    String headerValue() {
      return NAME
          + (serverNoContextTakeover ? "; server_no_context_takeover" : "")
          + (clientNoContextTakeover ? "; client_no_context_takeover" : "")
          + (serverMaxWindowBits < 15 ? "; server_max_window_bits=" + serverMaxWindowBits : "");
    }
  }

  private final Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
  private final SmallWindowDeflater smallWindow;
  private final Inflater inflater = new Inflater(true);
  private final boolean resetDeflater;
  private final boolean resetInflater;
  private final int maxInflatedBytes;
  private boolean closed;

  /**
   * @param server true on the server side; decides which no-context-takeover flag applies to which
   *     direction
   */
  PerMessageDeflate(final Agreement agreement, final boolean server, final int maxInflatedBytes) {
    this.resetDeflater =
        server ? agreement.serverNoContextTakeover() : agreement.clientNoContextTakeover();
    this.resetInflater =
        server ? agreement.clientNoContextTakeover() : agreement.serverNoContextTakeover();
    this.maxInflatedBytes = maxInflatedBytes;
    this.smallWindow =
        server && agreement.serverMaxWindowBits() < 15
            ? new SmallWindowDeflater(agreement.serverMaxWindowBits())
            : null;
  }

  /**
   * Server side: picks the first offer in the request that this implementation can honour.
   *
   * @return the agreement, or null if there is no offer or none can be honoured
   */
  static Agreement negotiate(final List<String> headerValues) {
    for (final String header : headerValues) {
      for (final String offer : header.split(",")) {
        final Agreement agreement = evaluate(offer);
        if (agreement != null) {
          return agreement;
        }
      }
    }
    return null;
  }

  private static Agreement evaluate(final String offer) {
    final String[] parts = offer.split(";");
    if (!parts[0].trim().equalsIgnoreCase(NAME)) {
      return null;
    }
    final Set<String> seen = new HashSet<>();
    boolean serverNoTakeover = false;
    boolean clientNoTakeover = false;
    int serverWindowBits = 15;
    for (int i = 1; i < parts.length; i++) {
      final String[] pair = parts[i].trim().split("=", 2);
      final String name = pair[0].trim().toLowerCase(Locale.ROOT);
      final String value = pair.length > 1 ? unquote(pair[1].trim()) : null;
      if (!KNOWN_PARAMETERS.contains(name) || !seen.add(name)) {
        return null;
      }
      switch (name) {
        case "server_no_context_takeover" -> {
          if (value != null) {
            return null;
          }
          serverNoTakeover = true;
        }
        case "client_no_context_takeover" -> {
          if (value != null) {
            return null;
          }
          clientNoTakeover = true;
        }
        case "server_max_window_bits" -> {
          if (value == null || !validWindowBits(value)) {
            return null;
          }
          serverWindowBits = Integer.parseInt(value);
        }
        default -> {
          if (value != null && !validWindowBits(value)) {
            return null;
          }
        }
      }
    }
    return new Agreement(serverNoTakeover, clientNoTakeover, serverWindowBits);
  }

  /** Client side: the extension header offered in the upgrade request. */
  static String clientOffer() {
    return NAME;
  }

  /**
   * Client side: reads the server's answer.
   *
   * @return the agreement, or null if the server did not accept the extension
   * @throws IllegalArgumentException if the server answered with something that was not offered
   */
  static Agreement acceptResponse(final List<String> headerValues) {
    final List<String> accepted = new ArrayList<>();
    for (final String header : headerValues) {
      accepted.addAll(Arrays.asList(header.split(",")));
    }
    if (accepted.isEmpty()) {
      return null;
    }
    if (accepted.size() != 1) {
      throw new IllegalArgumentException("more than one extension accepted");
    }
    final String[] parts = accepted.get(0).split(";");
    if (!parts[0].trim().equalsIgnoreCase(NAME)) {
      throw new IllegalArgumentException("unsupported extension " + parts[0].trim());
    }
    boolean serverNoTakeover = false;
    boolean clientNoTakeover = false;
    final Set<String> seen = new HashSet<>();
    for (int i = 1; i < parts.length; i++) {
      final String[] pair = parts[i].trim().split("=", 2);
      final String name = pair[0].trim().toLowerCase(Locale.ROOT);
      if (!seen.add(name)) {
        throw new IllegalArgumentException("repeated extension parameter " + name);
      }
      switch (name) {
        case "server_no_context_takeover" -> serverNoTakeover = true;
        case "client_no_context_takeover" -> clientNoTakeover = true;
        case "server_max_window_bits" -> {
          if (pair.length < 2 || !validWindowBits(unquote(pair[1].trim()))) {
            throw new IllegalArgumentException("invalid server_max_window_bits");
          }
        }
        default -> throw new IllegalArgumentException("unexpected extension parameter " + name);
      }
    }
    return new Agreement(serverNoTakeover, clientNoTakeover);
  }

  private static boolean validWindowBits(final String value) {
    try {
      final int bits = Integer.parseInt(value);
      return bits >= 8 && bits <= 15;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  private static String unquote(final String value) {
    return value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")
        ? value.substring(1, value.length() - 1)
        : value;
  }

  /**
   * Compresses one message. Calls must be made in the order the messages are sent, because the
   * window carries over from one message to the next unless context takeover was refused.
   */
  synchronized byte[] compress(final byte[] message) {
    if (closed) {
      throw new IllegalStateException("compressor closed");
    }
    if (smallWindow != null) {
      final byte[] compressed = smallWindow.deflate(message);
      if (resetDeflater) {
        smallWindow.reset();
      }
      return compressed;
    }
    deflater.setInput(message);
    final ByteArrayOutputStream out = new ByteArrayOutputStream(message.length / 2 + 16);
    final byte[] buffer = new byte[8192];
    int written;
    do {
      written = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH);
      out.write(buffer, 0, written);
    } while (written == buffer.length);
    if (resetDeflater) {
      deflater.reset();
    }
    final byte[] compressed = out.toByteArray();
    return Arrays.copyOf(compressed, compressed.length - TAIL.length);
  }

  /**
   * Decompresses one whole message.
   *
   * @throws WebSocketProtocolException with 1009 if the result exceeds the message limit, or 1007
   *     if the data is not valid deflate data
   */
  synchronized byte[] decompress(final byte[] compressed) {
    if (closed) {
      throw new IllegalStateException("decompressor closed");
    }
    final byte[] input = Arrays.copyOf(compressed, compressed.length + TAIL.length);
    System.arraycopy(TAIL, 0, input, compressed.length, TAIL.length);
    inflater.setInput(input);
    final ByteArrayOutputStream out =
        new ByteArrayOutputStream(Math.max(64, compressed.length * 2));
    final byte[] buffer = new byte[8192];
    try {
      while (true) {
        final int read = inflater.inflate(buffer);
        if (read > 0) {
          if ((long) out.size() + read > maxInflatedBytes) {
            throw new WebSocketProtocolException(1009, "decompressed message too large");
          }
          out.write(buffer, 0, read);
        } else if (inflater.needsInput() || inflater.finished()) {
          break;
        } else if (inflater.needsDictionary()) {
          throw new WebSocketProtocolException(1007, "compressed data needs a dictionary");
        }
      }
    } catch (final DataFormatException e) {
      throw new WebSocketProtocolException(1007, "invalid compressed data");
    } finally {
      if (resetInflater) {
        inflater.reset();
      }
    }
    return out.toByteArray();
  }

  synchronized void close() {
    if (!closed) {
      closed = true;
      deflater.end();
      inflater.end();
    }
  }
}
