package dev.gleipnir.http2;

import dev.gleipnir.http.HttpHeaders.Header;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Encodes header blocks as defined by RFC 7541. It uses the static table and Huffman coding but
 * never adds to the dynamic table, so the peer's table size setting needs no handling and header
 * values are never retained by the peer.
 */
final class HpackEncoder {

  private static final Map<String, Integer> FULL_MATCH = new HashMap<>();
  private static final Map<String, Integer> NAME_MATCH = new HashMap<>();

  static {
    for (int i = HpackTables.STATIC.length - 1; i >= 1; i--) {
      final String name = HpackTables.STATIC[i][0];
      final String value = HpackTables.STATIC[i][1];
      FULL_MATCH.put(name + '\0' + value, i);
      NAME_MATCH.put(name, i);
    }
  }

  byte[] encode(final List<Header> headers) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (final Header header : headers) {
      final String name = header.name();
      final String value = header.value();
      final Integer full = FULL_MATCH.get(name + '\0' + value);
      if (full != null) {
        writeInt(out, 0x80, 7, full);
        continue;
      }
      final Integer nameIndex = NAME_MATCH.get(name);
      if (nameIndex != null) {
        writeInt(out, 0x00, 4, nameIndex);
      } else {
        writeInt(out, 0x00, 4, 0);
        writeString(out, name);
      }
      writeString(out, value);
    }
    return out.toByteArray();
  }

  private static void writeString(final ByteArrayOutputStream out, final String text) {
    final byte[] raw = text.getBytes(StandardCharsets.ISO_8859_1);
    final int huffmanLength = Huffman.encodedLength(raw);
    if (huffmanLength < raw.length) {
      writeInt(out, 0x80, 7, huffmanLength);
      Huffman.encode(raw, out);
    } else {
      writeInt(out, 0x00, 7, raw.length);
      out.writeBytes(raw);
    }
  }

  private static void writeInt(
      final ByteArrayOutputStream out, final int pattern, final int prefixBits, final int value) {
    final int max = (1 << prefixBits) - 1;
    if (value < max) {
      out.write(pattern | value);
      return;
    }
    out.write(pattern | max);
    int rest = value - max;
    while (rest >= 128) {
      out.write((rest & 0x7F) | 0x80);
      rest >>>= 7;
    }
    out.write(rest);
  }
}
