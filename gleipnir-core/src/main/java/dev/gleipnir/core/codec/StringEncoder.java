package dev.gleipnir.core.codec;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/** Converts outbound {@link CharSequence} messages to {@link Buffer}. */
public final class StringEncoder implements ChannelHandler {

  private final Charset charset;

  public StringEncoder() {
    this(StandardCharsets.UTF_8);
  }

  public StringEncoder(final Charset charset) {
    this.charset = charset;
  }

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    if (msg instanceof CharSequence text) {
      final byte[] bytes = text.toString().getBytes(charset);
      final Buffer buffer = ctx.alloc().buffer(bytes.length);
      buffer.writeBytes(bytes);
      ctx.write(buffer);
    } else {
      ctx.write(msg);
    }
  }
}
