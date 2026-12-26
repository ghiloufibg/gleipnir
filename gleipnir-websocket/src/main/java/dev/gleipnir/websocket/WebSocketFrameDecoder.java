package dev.gleipnir.websocket;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import java.util.List;

/**
 * Splits the byte stream into {@link WebSocketFrame}s and checks every rule that can be checked on
 * a single frame: reserved bits, opcodes, control frame size and fragmentation, minimal length
 * encoding, and masking direction. Violations are reported as soon as the header shows them.
 */
final class WebSocketFrameDecoder extends ByteToMessageDecoder {

  private static final int MAX_CONTROL_PAYLOAD = 125;

  private final boolean expectMasked;
  private final long maxFramePayload;

  /**
   * @param expectMasked true on the server side: client frames must be masked, and server frames
   *     must not be
   * @param maxFramePayload the largest payload accepted in a single frame
   */
  WebSocketFrameDecoder(final boolean expectMasked, final long maxFramePayload) {
    this.expectMasked = expectMasked;
    this.maxFramePayload = maxFramePayload;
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
    final int opcode = first & 0x0F;
    final boolean masked = (second & 0x80) != 0;
    final int shortLength = second & 0x7F;

    validateFirstByte(first, opcode, fin);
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
    if (in.readableBytes() < headerLength + maskLength + payloadLength) {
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
    out.add(new WebSocketFrame(fin, opcode, payload));
  }

  private static void validateFirstByte(final int first, final int opcode, final boolean fin) {
    if ((first & 0x70) != 0) {
      throw new WebSocketProtocolException(
          1002, "reserved bits set without a negotiated extension");
    }
    final boolean known = opcode <= 0x2 || (opcode >= 0x8 && opcode <= 0xA);
    if (!known) {
      throw new WebSocketProtocolException(1002, "reserved opcode " + opcode);
    }
    if (opcode >= 0x8 && !fin) {
      throw new WebSocketProtocolException(1002, "fragmented control frame");
    }
  }
}
