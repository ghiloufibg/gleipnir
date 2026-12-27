package dev.gleipnir.http2;

import java.io.ByteArrayOutputStream;

/** The static Huffman code of RFC 7541 section 5.2. */
final class Huffman {

  /** Binary trie over the code table: child index per bit, or a negative leaf marker. */
  private static final int[][] TRIE = buildTrie();

  private static final int EOS = 256;

  private Huffman() {}

  private static int[][] buildTrie() {
    int[][] nodes = new int[600][2];
    int used = 1;
    for (int symbol = 0; symbol <= EOS; symbol++) {
      final int code = HpackTables.HUFFMAN_CODES[symbol];
      final int length = HpackTables.HUFFMAN_LENGTHS[symbol];
      int node = 0;
      for (int bit = length - 1; bit >= 0; bit--) {
        final int branch = (code >>> bit) & 1;
        if (bit == 0) {
          nodes[node][branch] = -(symbol + 1);
        } else {
          if (nodes[node][branch] == 0) {
            nodes[node][branch] = used++;
          }
          node = nodes[node][branch];
        }
      }
    }
    final int[][] trimmed = new int[used][];
    System.arraycopy(nodes, 0, trimmed, 0, used);
    return trimmed;
  }

  static int encodedLength(final byte[] data) {
    long bits = 0;
    for (final byte b : data) {
      bits += HpackTables.HUFFMAN_LENGTHS[b & 0xFF];
    }
    return (int) ((bits + 7) / 8);
  }

  static void encode(final byte[] data, final ByteArrayOutputStream out) {
    long buffer = 0;
    int pending = 0;
    for (final byte b : data) {
      final int symbol = b & 0xFF;
      buffer =
          (buffer << HpackTables.HUFFMAN_LENGTHS[symbol])
              | (HpackTables.HUFFMAN_CODES[symbol] & 0xFFFFFFFFL);
      pending += HpackTables.HUFFMAN_LENGTHS[symbol];
      while (pending >= 8) {
        out.write((int) (buffer >>> (pending - 8)) & 0xFF);
        pending -= 8;
      }
    }
    if (pending > 0) {
      out.write((int) ((buffer << (8 - pending)) | (0xFF >>> pending)) & 0xFF);
    }
  }

  /**
   * @throws Http2Exception COMPRESSION_ERROR on an EOS symbol, on padding longer than 7 bits or on
   *     padding that is not all ones
   */
  static byte[] decode(final byte[] data, final int offset, final int length) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream(length * 2);
    int node = 0;
    int bitsSinceSymbol = 0;
    boolean allOnes = true;
    for (int i = offset; i < offset + length; i++) {
      for (int bit = 7; bit >= 0; bit--) {
        final int branch = (data[i] >>> bit) & 1;
        final int next = TRIE[node][branch];
        bitsSinceSymbol++;
        allOnes &= branch == 1;
        if (next < 0) {
          final int symbol = -next - 1;
          if (symbol == EOS) {
            throw Http2Exception.connectionError(
                Http2Exception.COMPRESSION_ERROR, "EOS inside a Huffman string");
          }
          out.write(symbol);
          node = 0;
          bitsSinceSymbol = 0;
          allOnes = true;
        } else if (next == 0) {
          throw Http2Exception.connectionError(
              Http2Exception.COMPRESSION_ERROR, "invalid Huffman code");
        } else {
          node = next;
        }
      }
    }
    if (bitsSinceSymbol > 7 || !allOnes) {
      throw Http2Exception.connectionError(
          Http2Exception.COMPRESSION_ERROR, "invalid Huffman padding");
    }
    return out.toByteArray();
  }
}
