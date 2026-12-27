package dev.gleipnir.http2;

import dev.gleipnir.http.HttpHeaders.Header;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/** Decodes header blocks as defined by RFC 7541. One instance per connection and direction. */
final class HpackDecoder {

  private static final int ENTRY_OVERHEAD = 32;

  private final Deque<Header> dynamicTable = new ArrayDeque<>();
  private final int maxStringLength;
  private int tableSize;
  private int maxTableSize;
  private int allowedTableSize;

  /**
   * @param allowedTableSize the SETTINGS_HEADER_TABLE_SIZE this endpoint advertised; the peer may
   *     not resize the table beyond it
   * @param maxStringLength longest accepted literal, to bound memory
   */
  HpackDecoder(final int allowedTableSize, final int maxStringLength) {
    this.allowedTableSize = allowedTableSize;
    this.maxTableSize = allowedTableSize;
    this.maxStringLength = maxStringLength;
  }

  /** Called when this endpoint announces a new SETTINGS_HEADER_TABLE_SIZE. */
  void allowTableSize(final int size) {
    allowedTableSize = size;
  }

  /**
   * Decodes one complete header block.
   *
   * @throws Http2Exception COMPRESSION_ERROR if the block is malformed
   */
  List<Header> decode(final byte[] block) {
    final List<Header> headers = new ArrayList<>();
    final int[] position = {0};
    boolean fieldSeen = false;
    while (position[0] < block.length) {
      final int first = block[position[0]] & 0xFF;
      if ((first & 0x80) != 0) {
        final int index = readInt(block, position, 7);
        headers.add(lookup(index));
        fieldSeen = true;
      } else if ((first & 0x40) != 0) {
        final Header header = readLiteral(block, position, 6);
        add(header);
        headers.add(header);
        fieldSeen = true;
      } else if ((first & 0x20) != 0) {
        if (fieldSeen) {
          throw error("dynamic table size update after a header field");
        }
        final int newSize = readInt(block, position, 5);
        if (newSize > allowedTableSize) {
          throw error("dynamic table size update above the advertised limit");
        }
        maxTableSize = newSize;
        evictToFit(0);
      } else {
        headers.add(readLiteral(block, position, 4));
        fieldSeen = true;
      }
    }
    return headers;
  }

  private Header readLiteral(final byte[] block, final int[] position, final int prefixBits) {
    final int nameIndex = readInt(block, position, prefixBits);
    final String name = nameIndex == 0 ? readString(block, position) : lookup(nameIndex).name();
    final String value = readString(block, position);
    return new Header(name, value);
  }

  private Header lookup(final int index) {
    if (index <= 0) {
      throw error("header index 0");
    }
    if (index < HpackTables.STATIC.length) {
      final String[] entry = HpackTables.STATIC[index];
      return new Header(entry[0], entry[1]);
    }
    int remaining = index - HpackTables.STATIC.length;
    for (final Header header : dynamicTable) {
      if (remaining-- == 0) {
        return header;
      }
    }
    throw error("header index " + index + " is outside the table");
  }

  private void add(final Header header) {
    final int size = entrySize(header);
    evictToFit(size);
    if (size <= maxTableSize) {
      dynamicTable.addFirst(header);
      tableSize += size;
    }
  }

  private void evictToFit(final int incoming) {
    while (!dynamicTable.isEmpty() && tableSize + incoming > maxTableSize) {
      tableSize -= entrySize(dynamicTable.removeLast());
    }
  }

  private static int entrySize(final Header header) {
    return header.name().length() + header.value().length() + ENTRY_OVERHEAD;
  }

  private String readString(final byte[] block, final int[] position) {
    if (position[0] >= block.length) {
      throw error("truncated string literal");
    }
    final boolean huffman = (block[position[0]] & 0x80) != 0;
    final int length = readInt(block, position, 7);
    if (length > block.length - position[0]) {
      throw error("string literal longer than the block");
    }
    if (length > maxStringLength) {
      throw error("string literal over the limit");
    }
    final byte[] raw =
        huffman
            ? Huffman.decode(block, position[0], length)
            : java.util.Arrays.copyOfRange(block, position[0], position[0] + length);
    position[0] += length;
    if (raw.length > maxStringLength) {
      throw error("string literal over the limit");
    }
    return new String(raw, StandardCharsets.ISO_8859_1);
  }

  private static int readInt(final byte[] block, final int[] position, final int prefixBits) {
    if (position[0] >= block.length) {
      throw error("truncated integer");
    }
    final int mask = (1 << prefixBits) - 1;
    long value = block[position[0]++] & mask;
    if (value < mask) {
      return (int) value;
    }
    int shift = 0;
    while (true) {
      if (position[0] >= block.length) {
        throw error("truncated integer");
      }
      final int next = block[position[0]++] & 0xFF;
      value += (long) (next & 0x7F) << shift;
      if (value > Integer.MAX_VALUE) {
        throw error("integer too large");
      }
      if ((next & 0x80) == 0) {
        return (int) value;
      }
      shift += 7;
      if (shift > 28) {
        throw error("integer too long");
      }
    }
  }

  private static Http2Exception error(final String message) {
    return Http2Exception.connectionError(Http2Exception.COMPRESSION_ERROR, message);
  }
}
