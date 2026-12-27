package dev.gleipnir.core.codec;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import java.util.List;

/**
 * Splits a stream of length-prefixed frames. Emits the payload of each frame, without its prefix,
 * as a new heap {@link Buffer}.
 */
public final class LengthFieldFrameDecoder extends ByteToMessageDecoder {

  private static final int MAX_VARINT_BYTES = 5;

  private final LengthFieldType type;
  private final int maxFrameLength;

  public LengthFieldFrameDecoder(final LengthFieldType type, final int maxFrameLength) {
    if (maxFrameLength < 0) {
      throw new GleipnirCodecException("maxFrameLength must not be negative");
    }
    this.type = type;
    this.maxFrameLength = maxFrameLength;
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    final int start = in.readerIndex();
    final int available = in.readableBytes();
    final long length;
    final int prefixBytes;
    switch (type) {
      case BYTE -> {
        if (available < 1) {
          return;
        }
        length = in.getUnsignedByte(start);
        prefixBytes = 1;
      }
      case SHORT -> {
        if (available < 2) {
          return;
        }
        length = in.getShort(start) & 0xFFFFL;
        prefixBytes = 2;
      }
      case INT -> {
        if (available < 4) {
          return;
        }
        length = in.getInt(start) & 0xFFFFFFFFL;
        prefixBytes = 4;
      }
      case LONG -> {
        if (available < 8) {
          return;
        }
        length = in.getLong(start);
        prefixBytes = 8;
      }
      case VARINT -> {
        long value = 0;
        int used = 0;
        boolean complete = false;
        while (used < Math.min(available, MAX_VARINT_BYTES)) {
          final int b = in.getUnsignedByte(start + used);
          value |= (long) (b & 0x7F) << (7 * used);
          used++;
          if ((b & 0x80) == 0) {
            complete = true;
            break;
          }
        }
        if (!complete) {
          if (used >= MAX_VARINT_BYTES) {
            throw new GleipnirCodecException("length prefix longer than 5 bytes");
          }
          return;
        }
        length = value;
        prefixBytes = used;
      }
      default -> throw new GleipnirCodecException("unsupported length field " + type);
    }
    if (length < 0 || length > maxFrameLength) {
      throw new GleipnirCodecException(
          "frame length " + length + " exceeds maximum " + maxFrameLength);
    }
    if (available - prefixBytes < length) {
      return;
    }
    in.skipBytes(prefixBytes);
    out.add(Buffer.wrap(in.readBytes((int) length)));
  }
}
