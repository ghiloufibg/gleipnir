package dev.gleipnir.core.codec;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import java.util.List;

/** Splits a stream at a delimiter byte sequence. Emits each frame as a new heap {@link Buffer}. */
public final class DelimiterFrameDecoder extends ByteToMessageDecoder {

  private static final byte[] LINE_FEED = {'\n'};

  private final byte[] delimiter;
  private final int maxFrameLength;
  private final boolean stripDelimiter;
  private final boolean stripCarriageReturn;

  public DelimiterFrameDecoder(
      final byte[] delimiter, final int maxFrameLength, final boolean stripDelimiter) {
    this(delimiter, maxFrameLength, stripDelimiter, false);
  }

  private DelimiterFrameDecoder(
      final byte[] delimiter,
      final int maxFrameLength,
      final boolean stripDelimiter,
      final boolean stripCarriageReturn) {
    if (delimiter.length == 0) {
      throw new GleipnirCodecException("delimiter must not be empty");
    }
    this.delimiter = delimiter.clone();
    this.maxFrameLength = maxFrameLength;
    this.stripDelimiter = stripDelimiter;
    this.stripCarriageReturn = stripCarriageReturn;
  }

  /** Lines terminated by {@code \n} or {@code \r\n}, delivered without the terminator. */
  public static DelimiterFrameDecoder lines(final int maxLineLength) {
    return new DelimiterFrameDecoder(LINE_FEED, maxLineLength, true, true);
  }

  @Override
  protected void decode(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    final int index = in.indexOf(delimiter);
    if (index < 0) {
      if (in.readableBytes() > maxFrameLength) {
        throw new GleipnirCodecException(
            "no delimiter within " + maxFrameLength + " bytes; frame too long");
      }
      return;
    }
    int length = index - in.readerIndex();
    final int consumed = length + delimiter.length;
    if (stripCarriageReturn && length > 0 && in.getByte(index - 1) == '\r') {
      length--;
    }
    if (length > maxFrameLength) {
      throw new GleipnirCodecException("frame length " + length + " exceeds " + maxFrameLength);
    }
    final int frameLength = stripDelimiter ? length : consumed;
    out.add(Buffer.wrap(in.readBytes(frameLength)));
    in.skipBytes(consumed - frameLength);
  }
}
