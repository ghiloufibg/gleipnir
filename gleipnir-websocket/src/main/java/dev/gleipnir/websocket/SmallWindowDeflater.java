package dev.gleipnir.websocket;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

/**
 * A raw deflate (RFC 1951) compressor with a window of 256 bytes to 32 KiB, used where the JDK
 * {@link java.util.zip.Deflater} cannot be used because it always has a 32 KiB window.
 *
 * <p>Greedy LZ77 with hash chains and the fixed Huffman code, so the ratio is lower than zlib's.
 * Every call ends on a byte boundary with a sync flush (the empty stored block's {@code 00 00 FF
 * FF} is left off, as {@code permessage-deflate} requires). With context takeover the last window
 * of input stays available to the next call. Not thread-safe.
 */
final class SmallWindowDeflater {

  private static final int MIN_MATCH = 3;
  private static final int MAX_MATCH = 258;
  private static final int MAX_CHAIN = 32;
  private static final int HASH_BITS = 15;

  private static final int[] LENGTH_BASE = {
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258
  };
  private static final int[] LENGTH_EXTRA = {
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0
  };
  private static final int[] DIST_BASE = {
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049,
    3073, 4097, 6145, 8193, 12289, 16385, 24577
  };
  private static final int[] DIST_EXTRA = {
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13
  };

  private final int windowSize;
  private byte[] history = new byte[0];

  private ByteArrayOutputStream out;
  private long bitBuffer;
  private int bitCount;

  /**
   * @param windowBits base-2 logarithm of the window size, 8 to 15
   */
  SmallWindowDeflater(final int windowBits) {
    if (windowBits < 8 || windowBits > 15) {
      throw new IllegalArgumentException("windowBits must be 8..15: " + windowBits);
    }
    this.windowSize = 1 << windowBits;
  }

  /** Forgets the window, as when context takeover is refused. */
  void reset() {
    history = new byte[0];
  }

  /** Compresses one message; the result ends at a byte boundary after a sync flush. */
  byte[] deflate(final byte[] message) {
    final byte[] data = Arrays.copyOf(history, history.length + message.length);
    System.arraycopy(message, 0, data, history.length, message.length);
    final int start = history.length;

    out = new ByteArrayOutputStream(message.length / 2 + 16);
    bitBuffer = 0;
    bitCount = 0;
    writeBits(0, 1);
    writeBits(1, 2);

    final int[] head = new int[1 << HASH_BITS];
    Arrays.fill(head, -1);
    final int[] prev = new int[data.length];
    for (int i = 0; i < start; i++) {
      insert(head, prev, data, i);
    }

    int i = start;
    while (i < data.length) {
      int bestLength = 0;
      int bestDistance = 0;
      if (i + MIN_MATCH <= data.length) {
        final int maxLength = Math.min(MAX_MATCH, data.length - i);
        int candidate = head[hash(data, i)];
        int chain = 0;
        while (candidate >= 0 && i - candidate <= windowSize && chain++ < MAX_CHAIN) {
          int length = 0;
          while (length < maxLength && data[candidate + length] == data[i + length]) {
            length++;
          }
          if (length > bestLength) {
            bestLength = length;
            bestDistance = i - candidate;
            if (length == maxLength) {
              break;
            }
          }
          candidate = prev[candidate];
        }
      }
      if (bestLength >= MIN_MATCH) {
        writeMatch(bestLength, bestDistance);
        for (int k = 0; k < bestLength; k++) {
          insert(head, prev, data, i + k);
        }
        i += bestLength;
      } else {
        writeLiteral(data[i] & 0xFF);
        insert(head, prev, data, i);
        i++;
      }
    }
    writeSymbol(256);

    // An empty stored block pads to a byte boundary; its LEN and NLEN bytes are the part the
    // extension removes.
    writeBits(0, 3);
    if (bitCount > 0) {
      writeBits(0, 8 - bitCount);
    }

    final int keep = Math.min(windowSize, data.length);
    history = Arrays.copyOfRange(data, data.length - keep, data.length);
    final byte[] result = out.toByteArray();
    out = null;
    return result;
  }

  private static int hash(final byte[] data, final int i) {
    final int value = (data[i] & 0xFF) | (data[i + 1] & 0xFF) << 8 | (data[i + 2] & 0xFF) << 16;
    return (value * 0x9E3779B1) >>> (32 - HASH_BITS);
  }

  private static void insert(final int[] head, final int[] prev, final byte[] data, final int i) {
    if (i + MIN_MATCH <= data.length) {
      final int h = hash(data, i);
      prev[i] = head[h];
      head[h] = i;
    }
  }

  private void writeMatch(final int length, final int distance) {
    int lengthCode = LENGTH_BASE.length - 1;
    while (LENGTH_BASE[lengthCode] > length) {
      lengthCode--;
    }
    writeSymbol(257 + lengthCode);
    writeBits(length - LENGTH_BASE[lengthCode], LENGTH_EXTRA[lengthCode]);

    int distanceCode = DIST_BASE.length - 1;
    while (DIST_BASE[distanceCode] > distance) {
      distanceCode--;
    }
    writeHuffman(distanceCode, 5);
    writeBits(distance - DIST_BASE[distanceCode], DIST_EXTRA[distanceCode]);
  }

  private void writeLiteral(final int value) {
    writeSymbol(value);
  }

  /** Writes a literal/length symbol with the fixed Huffman code of RFC 1951 section 3.2.6. */
  private void writeSymbol(final int symbol) {
    if (symbol < 144) {
      writeHuffman(0x30 + symbol, 8);
    } else if (symbol < 256) {
      writeHuffman(0x190 + symbol - 144, 9);
    } else if (symbol < 280) {
      writeHuffman(symbol - 256, 7);
    } else {
      writeHuffman(0xC0 + symbol - 280, 8);
    }
  }

  /** Huffman codes are packed most significant bit first, everything else least significant. */
  private void writeHuffman(final int code, final int length) {
    writeBits(Integer.reverse(code) >>> (32 - length), length);
  }

  private void writeBits(final int value, final int count) {
    bitBuffer |= (long) value << bitCount;
    bitCount += count;
    while (bitCount >= 8) {
      out.write((int) (bitBuffer & 0xFF));
      bitBuffer >>>= 8;
      bitCount -= 8;
    }
  }
}
