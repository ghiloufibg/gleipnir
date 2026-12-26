package dev.gleipnir.core.codec;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/** Converts inbound {@link Buffer} frames to {@link String}. Place it after a frame decoder. */
public final class StringDecoder implements ChannelHandler {

  private final Charset charset;

  public StringDecoder() {
    this(StandardCharsets.UTF_8);
  }

  public StringDecoder(final Charset charset) {
    this.charset = charset;
  }

  @Override
  public void channelRead(final ChannelContext ctx, final Object msg) {
    if (msg instanceof Buffer buffer) {
      try {
        ctx.fireChannelRead(buffer.toString(charset));
      } finally {
        buffer.release();
      }
    } else {
      ctx.fireChannelRead(msg);
    }
  }
}
