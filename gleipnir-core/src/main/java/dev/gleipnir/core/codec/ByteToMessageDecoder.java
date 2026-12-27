package dev.gleipnir.core.codec;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns a byte stream into messages. Incoming buffers are appended to an internal cumulation, so a
 * subclass sees the same bytes whether they arrived in one piece, split at any point, or glued
 * together with other messages.
 *
 * <p>A {@link #decode} call must either consume bytes, add output, or do neither because more bytes
 * are needed. Throwing {@link GleipnirCodecException} marks the stream corrupted: all later bytes
 * are discarded.
 */
public abstract class ByteToMessageDecoder implements ChannelHandler {

  private static final int DISCARD_THRESHOLD = 4096;

  private Buffer cumulation = Buffer.heap(256);
  private boolean corrupted;

  /**
   * Decodes as many messages as possible from {@code in}.
   *
   * @param in the accumulated bytes; advance its reader index past what was consumed
   * @param out receives decoded messages in order
   */
  protected abstract void decode(ChannelContext ctx, Buffer in, List<Object> out);

  /** Called when the channel closes with bytes left over; by default tries {@link #decode}. */
  protected void decodeLast(final ChannelContext ctx, final Buffer in, final List<Object> out) {
    decode(ctx, in, out);
  }

  /**
   * Called once when the channel closes, after {@link #decodeLast}; lets a decoder finish a message
   * that is delimited by the end of the stream.
   */
  protected void endOfStream(final ChannelContext ctx, final List<Object> out) {}

  @Override
  public void channelRead(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Buffer incoming)) {
      ctx.fireChannelRead(msg);
      return;
    }
    if (corrupted) {
      incoming.release();
      return;
    }
    try {
      cumulation.writeBytes(incoming);
    } finally {
      incoming.release();
    }
    decodeAvailable(ctx, false);
    compact();
  }

  @Override
  public void channelInactive(final ChannelContext ctx) {
    if (!corrupted) {
      try {
        if (cumulation.isReadable()) {
          decodeAvailable(ctx, true);
        }
        final List<Object> out = new ArrayList<>();
        endOfStream(ctx, out);
        flush(ctx, out);
      } finally {
        cumulation.clear();
      }
    }
    ctx.fireChannelInactive();
  }

  @Override
  public void handlerRemoved(final ChannelContext ctx) {
    if (cumulation.isReadable()) {
      ctx.fireChannelRead(cumulation.copy());
      cumulation.clear();
    }
  }

  private void decodeAvailable(final ChannelContext ctx, final boolean last) {
    final List<Object> out = new ArrayList<>();
    while (cumulation.isReadable()) {
      final int before = cumulation.readableBytes();
      try {
        if (last) {
          decodeLast(ctx, cumulation, out);
        } else {
          decode(ctx, cumulation, out);
        }
      } catch (final GleipnirCodecException e) {
        corrupted = true;
        cumulation.clear();
        flush(ctx, out);
        throw e;
      }
      final boolean consumed = cumulation.readableBytes() != before;
      if (out.isEmpty() && !consumed) {
        return;
      }
      if (!out.isEmpty() && !consumed) {
        throw new GleipnirCodecException(
            getClass().getSimpleName() + " produced output without consuming bytes");
      }
      flush(ctx, out);
      if (last) {
        return;
      }
    }
  }

  private void flush(final ChannelContext ctx, final List<Object> out) {
    final List<Object> ready = new ArrayList<>(out);
    out.clear();
    for (final Object message : ready) {
      ctx.fireChannelRead(message);
    }
  }

  private void compact() {
    if (!cumulation.isReadable()) {
      cumulation.clear();
    } else if (cumulation.readerIndex() > DISCARD_THRESHOLD) {
      cumulation.discardReadBytes();
    }
  }
}
