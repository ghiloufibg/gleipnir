package dev.gleipnir.http2;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.codec.ByteToMessageDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * Reads the client connection preface and then splits the byte stream into {@link Http2Frame}s.
 * Only the frame size limit is checked here; the rules for each frame type are applied by {@link
 * Http2Connection}.
 */
final class Http2FrameDecoder extends ByteToMessageDecoder {

  static final byte[] PREFACE =
      "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

  private final int maxFrameSize;
  private boolean prefaceSeen;

  Http2FrameDecoder(final int maxFrameSize) {
    this.maxFrameSize = maxFrameSize;
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    if (!prefaceSeen) {
      final int available = Math.min(in.readableBytes(), PREFACE.length);
      for (int i = 0; i < available; i++) {
        if (in.getByte(in.readerIndex() + i) != PREFACE[i]) {
          throw Http2Exception.connectionError(
              Http2Exception.PROTOCOL_ERROR, "invalid connection preface");
        }
      }
      if (available < PREFACE.length) {
        return;
      }
      in.skipBytes(PREFACE.length);
      prefaceSeen = true;
    }
    if (in.readableBytes() < Http2Frame.HEADER_LENGTH) {
      return;
    }
    final int start = in.readerIndex();
    final int length =
        (in.getUnsignedByte(start) << 16)
            | (in.getUnsignedByte(start + 1) << 8)
            | in.getUnsignedByte(start + 2);
    if (length > maxFrameSize) {
      throw Http2Exception.connectionError(
          Http2Exception.FRAME_SIZE_ERROR, "frame of " + length + " bytes exceeds the limit");
    }
    if (in.readableBytes() < Http2Frame.HEADER_LENGTH + length) {
      return;
    }
    final int type = in.getUnsignedByte(start + 3);
    final int flags = in.getUnsignedByte(start + 4);
    final int streamId = in.getInt(start + 5) & 0x7FFFFFFF;
    in.skipBytes(Http2Frame.HEADER_LENGTH);
    final byte[] payload = in.readBytes(length);
    out.add(new Http2Frame(type, flags, streamId, payload));
  }

  /** True if the bytes begin like the client preface, or could still become it. */
  static boolean looksLikePreface(final Buffer in) {
    final int available = Math.min(in.readableBytes(), PREFACE.length);
    final byte[] head = new byte[available];
    for (int i = 0; i < available; i++) {
      head[i] = in.getByte(in.readerIndex() + i);
    }
    return Arrays.equals(head, Arrays.copyOf(PREFACE, available));
  }
}
