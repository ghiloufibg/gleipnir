package dev.gleipnir.websocket;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.security.SecureRandom;

/** Turns outbound {@link WebSocketFrame}s into bytes, masking them when acting as a client. */
final class WebSocketFrameEncoder implements ChannelHandler {

  private static final SecureRandom RANDOM = new SecureRandom();

  private final boolean mask;

  WebSocketFrameEncoder(final boolean mask) {
    this.mask = mask;
  }

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof WebSocketFrame frame)) {
      ctx.write(msg);
      return;
    }
    final byte[] payload = frame.payload();
    final int lengthBytes = payload.length < 126 ? 0 : payload.length < 0x10000 ? 2 : 8;
    final Buffer out = ctx.alloc().buffer(2 + lengthBytes + (mask ? 4 : 0) + payload.length);
    out.writeByte((frame.fin() ? 0x80 : 0) | (frame.compressed() ? 0x40 : 0) | frame.opcode());
    final int maskBit = mask ? 0x80 : 0;
    if (payload.length < 126) {
      out.writeByte(maskBit | payload.length);
    } else if (payload.length < 0x10000) {
      out.writeByte(maskBit | 126).writeShort(payload.length);
    } else {
      out.writeByte(maskBit | 127).writeLong(payload.length);
    }
    if (mask) {
      final byte[] key = new byte[4];
      RANDOM.nextBytes(key);
      out.writeBytes(key);
      final byte[] masked = new byte[payload.length];
      for (int i = 0; i < payload.length; i++) {
        masked[i] = (byte) (payload[i] ^ key[i & 3]);
      }
      out.writeBytes(masked);
    } else {
      out.writeBytes(payload);
    }
    ctx.write(out);
  }
}
