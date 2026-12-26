package dev.gleipnir.websocket;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Checks UTF-8 incrementally, so an invalid text message can be rejected as soon as the bad byte
 * arrives rather than after the last fragment. Strict: no overlong forms, no surrogates, nothing
 * above U+10FFFF.
 */
final class Utf8Validator {

  private static final byte[] NONE = new byte[0];

  private final CharsetDecoder decoder =
      StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT);
  private final CharBuffer scratch = CharBuffer.allocate(4096);
  private byte[] carry = NONE;

  void reset() {
    decoder.reset();
    carry = NONE;
  }

  /**
   * Feeds the next bytes of the text.
   *
   * @param last true if this ends the text, so a character cut in half is an error
   * @return false if the bytes so far cannot be valid UTF-8
   */
  boolean accept(final byte[] data, final boolean last) {
    final byte[] all = join(carry, data);
    final ByteBuffer in = ByteBuffer.wrap(all);
    while (true) {
      scratch.clear();
      final CoderResult result = decoder.decode(in, scratch, last);
      if (result.isError()) {
        return false;
      }
      if (!result.isOverflow()) {
        break;
      }
    }
    if (last) {
      scratch.clear();
      return !decoder.flush(scratch).isError() && !in.hasRemaining();
    }
    carry = new byte[in.remaining()];
    in.get(carry);
    return carry.length == 0 || prefixCanBeCompleted(carry);
  }

  /**
   * The JDK decoder waits for a whole sequence before judging it. A cut-off sequence can already be
   * hopeless after one or two bytes, for example F4 90 (above U+10FFFF), and must be rejected now.
   */
  private static boolean prefixCanBeCompleted(final byte[] prefix) {
    final int lead = prefix[0] & 0xFF;
    if (prefix.length >= 2) {
      final int second = prefix[1] & 0xFF;
      final int low = lead == 0xE0 ? 0xA0 : lead == 0xF0 ? 0x90 : 0x80;
      final int high = lead == 0xED ? 0x9F : lead == 0xF4 ? 0x8F : 0xBF;
      if (second < low || second > high) {
        return false;
      }
    }
    return prefix.length < 3 || (prefix[2] & 0xC0) == 0x80;
  }

  private static byte[] join(final byte[] first, final byte[] second) {
    if (first.length == 0) {
      return second;
    }
    final byte[] all = new byte[first.length + second.length];
    System.arraycopy(first, 0, all, 0, first.length);
    System.arraycopy(second, 0, all, first.length, second.length);
    return all;
  }
}
