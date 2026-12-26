package dev.gleipnir.core.codec;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;

/** Prepends a length prefix to every outbound {@link Buffer}. */
public final class LengthFieldFrameEncoder implements ChannelHandler {

  private final LengthFieldType type;
  private final int maxFrameLength;

  public LengthFieldFrameEncoder(final LengthFieldType type, final int maxFrameLength) {
    this.type = type;
    this.maxFrameLength = maxFrameLength;
  }

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Buffer payload)) {
      ctx.write(msg);
      return;
    }
    final int length = payload.readableBytes();
    try {
      checkLength(length);
      final Buffer frame = ctx.alloc().buffer(length + 10);
      try {
        writePrefix(frame, length);
        frame.writeBytes(payload);
      } catch (final RuntimeException e) {
        frame.release();
        throw e;
      }
      ctx.write(frame);
    } finally {
      payload.release();
    }
  }

  private void checkLength(final int length) {
    final long limit =
        switch (type) {
          case BYTE -> 0xFF;
          case SHORT -> 0xFFFF;
          case INT, LONG, VARINT -> Integer.MAX_VALUE;
        };
    if (length > maxFrameLength || length > limit) {
      throw new GleipnirCodecException(
          "frame of " + length + " bytes does not fit " + type + " / max " + maxFrameLength);
    }
  }

  private void writePrefix(final Buffer frame, final int length) {
    switch (type) {
      case BYTE -> frame.writeByte(length);
      case SHORT -> frame.writeShort(length);
      case INT -> frame.writeInt(length);
      case LONG -> frame.writeLong(length);
      case VARINT -> frame.writeVarInt(length);
    }
  }
}
