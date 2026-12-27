package dev.gleipnir.http2;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;

/** Turns outbound {@link Http2Frame}s into bytes. */
final class Http2FrameEncoder implements ChannelHandler {

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Http2Frame frame)) {
      ctx.write(msg);
      return;
    }
    final byte[] payload = frame.payload();
    final Buffer out = ctx.alloc().buffer(Http2Frame.HEADER_LENGTH + payload.length);
    out.writeByte(payload.length >>> 16)
        .writeByte(payload.length >>> 8)
        .writeByte(payload.length)
        .writeByte(frame.type())
        .writeByte(frame.flags())
        .writeInt(frame.streamId() & 0x7FFFFFFF)
        .writeBytes(payload);
    ctx.write(out);
  }
}
