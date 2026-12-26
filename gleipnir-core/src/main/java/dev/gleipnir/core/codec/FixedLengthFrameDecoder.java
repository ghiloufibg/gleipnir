package dev.gleipnir.core.codec;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import java.util.List;

/** Splits a stream into frames of exactly {@code frameLength} bytes. */
public final class FixedLengthFrameDecoder extends ByteToMessageDecoder {

  private final int frameLength;

  public FixedLengthFrameDecoder(final int frameLength) {
    if (frameLength <= 0) {
      throw new GleipnirCodecException("frameLength must be positive");
    }
    this.frameLength = frameLength;
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    if (in.readableBytes() >= frameLength) {
      out.add(Buffer.wrap(in.readBytes(frameLength)));
    }
  }
}
