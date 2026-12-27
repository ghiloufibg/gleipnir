package dev.gleipnir.websocket;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import java.util.List;

/**
 * Splits the byte stream into {@link WebSocketFrame}s and checks every rule that can be checked on
 * a single frame: reserved bits, opcodes, control frame size and fragmentation, minimal length
 * encoding, and masking direction. Violations are reported as soon as the header shows them.
 *
 * <p>Uncompressed text is also checked for UTF-8 while a frame is still arriving, so a bad byte
 * fails the connection without waiting for the rest of the payload.
 */
final class WebSocketFrameDecoder extends ByteToMessageDecoder {

  private static final int MAX_CONTROL_PAYLOAD = 125;

  private final boolean expectMasked;
  private final long maxFramePayload;
  private final boolean allowCompression;

  private final Utf8Validator earlyValidator = new Utf8Validator();
  private boolean frameInProgress;
  private boolean textMessage;
  private boolean compressedMessage;
  private int validatedInFrame;

  /**
   * @param expectMasked true on the server side: client frames must be masked, and server frames
   *     must not be
   * @param maxFramePayload the largest payload accepted in a single frame
   */
  WebSocketFrameDecoder(final boolean expectMasked, final long maxFramePayload) {
    this(expectMasked, maxFramePayload, false);
  }

  /**
   * @param allowCompression true if {@code permessage-deflate} was negotiated, which permits RSV1
   *     on the first frame of a data message
   */
  WebSocketFrameDecoder(
      final boolean expectMasked, final long maxFramePayload, final boolean allowCompression) {
    this.expectMasked = expectMasked;
    this.maxFramePayload = maxFramePayload;
    this.allowCompression = allowCompression;
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    if (in.readableBytes() < 2) {
      return;
    }
    final int start = in.readerIndex();
    final int first = in.getUnsignedByte(start);
    final int second = in.getUnsignedByte(start + 1);
    final boolean fin = (first & 0x80) != 0;
    final boolean compressed = (first & 0x40) != 0;
    final int opcode = first & 0x0F;
    final boolean masked = (second & 0x80) != 0;
    final int shortLength = second & 0x7F;

    validateFirstByte(first, opcode, fin, compressed);
    if (masked != expectMasked) {
      throw new WebSocketProtocolException(
          1002, masked ? "unexpected masked frame" : "client frames must be masked");
    }
    if (opcode >= 0x8 && shortLength > MAX_CONTROL_PAYLOAD) {
      throw new WebSocketProtocolException(1002, "control frame payload over 125 bytes");
    }

    int headerLength = 2;
    final long payloadLength;
    if (shortLength < 126) {
      payloadLength = shortLength;
    } else if (shortLength == 126) {
      if (in.readableBytes() < 4) {
        return;
      }
      payloadLength = in.getShort(start + 2) & 0xFFFFL;
      headerLength += 2;
      if (payloadLength < 126) {
        throw new WebSocketProtocolException(1002, "non-minimal payload length");
      }
    } else {
      if (in.readableBytes() < 10) {
        return;
      }
      payloadLength = in.getLong(start + 2);
      headerLength += 8;
      if (payloadLength < 0 || payloadLength < 0x10000) {
        throw new WebSocketProtocolException(1002, "invalid or non-minimal payload length");
      }
    }
    if (payloadLength > maxFramePayload) {
      throw new WebSocketProtocolException(1009, "frame payload too large");
    }
    final int maskLength = masked ? 4 : 0;
    if (!frameInProgress) {
      beginFrame(opcode, compressed);
    }
    final long available = in.readableBytes() - headerLength - maskLength;
    if (available < payloadLength) {
      validatePartialText(in, opcode, start + headerLength, masked, (int) Math.max(available, 0));
      return;
    }
    in.skipBytes(headerLength);
    final byte[] maskKey = masked ? in.readBytes(4) : null;
    final byte[] payload = in.readBytes((int) payloadLength);
    if (masked) {
      for (int i = 0; i < payload.length; i++) {
        payload[i] ^= maskKey[i & 3];
      }
    }
    finishFrame(opcode, fin, payload);
    out.add(new WebSocketFrame(fin, opcode, payload, compressed));
  }

  private void beginFrame(final int opcode, final boolean compressed) {
    frameInProgress = true;
    validatedInFrame = 0;
    if (opcode == WebSocketFrame.TEXT || opcode == WebSocketFrame.BINARY) {
      textMessage = opcode == WebSocketFrame.TEXT;
      compressedMessage = compressed;
      earlyValidator.reset();
    }
  }

  /** Feeds the payload bytes that arrived since the last call to the early UTF-8 check. */
  private void validatePartialText(
      final Buffer in,
      final int opcode,
      final int payloadStart,
      final boolean masked,
      final int available) {
    if (!checksText(opcode) || available <= validatedInFrame) {
      return;
    }
    final int maskStart = payloadStart;
    final int dataStart = payloadStart + (masked ? 4 : 0);
    final byte[] chunk = new byte[available - validatedInFrame];
    for (int i = 0; i < chunk.length; i++) {
      final int index = validatedInFrame + i;
      final int raw = in.getUnsignedByte(dataStart + index);
      chunk[i] = (byte) (masked ? raw ^ in.getUnsignedByte(maskStart + (index & 3)) : raw);
    }
    validatedInFrame = available;
    if (!earlyValidator.accept(chunk, false)) {
      throw new WebSocketProtocolException(1007, "invalid UTF-8 in text message");
    }
  }

  private void finishFrame(final int opcode, final boolean fin, final byte[] payload) {
    if (checksText(opcode) && validatedInFrame < payload.length) {
      final byte[] rest = java.util.Arrays.copyOfRange(payload, validatedInFrame, payload.length);
      if (!earlyValidator.accept(rest, fin)) {
        throw new WebSocketProtocolException(1007, "invalid UTF-8 in text message");
      }
    } else if (checksText(opcode) && fin && !earlyValidator.accept(new byte[0], true)) {
      throw new WebSocketProtocolException(1007, "invalid UTF-8 in text message");
    }
    frameInProgress = false;
    validatedInFrame = 0;
    if (opcode < 0x8 && fin) {
      textMessage = false;
      compressedMessage = false;
    }
  }

  private boolean checksText(final int opcode) {
    return textMessage
        && !compressedMessage
        && (opcode == WebSocketFrame.TEXT || opcode == WebSocketFrame.CONTINUATION);
  }

  private void validateFirstByte(
      final int first, final int opcode, final boolean fin, final boolean compressed) {
    if ((first & 0x30) != 0) {
      throw new WebSocketProtocolException(
          1002, "reserved bits set without a negotiated extension");
    }
    final boolean known = opcode <= 0x2 || (opcode >= 0x8 && opcode <= 0xA);
    if (!known) {
      throw new WebSocketProtocolException(1002, "reserved opcode " + opcode);
    }
    if (compressed && !(allowCompression && (opcode == 0x1 || opcode == 0x2))) {
      throw new WebSocketProtocolException(
          1002, "RSV1 set without a negotiated extension or on a frame that cannot be compressed");
    }
    if (opcode >= 0x8 && !fin) {
      throw new WebSocketProtocolException(1002, "fragmented control frame");
    }
  }
}
