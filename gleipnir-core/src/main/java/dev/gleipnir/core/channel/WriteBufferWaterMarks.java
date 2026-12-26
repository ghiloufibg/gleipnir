package dev.gleipnir.core.channel;

import dev.gleipnir.core.GleipnirChannelException;

/**
 * Outbound queue limits in bytes: above {@code high} a channel becomes not writable, below {@code
 * low} it becomes writable again.
 */
public record WriteBufferWaterMarks(int low, int high) {

  public static final WriteBufferWaterMarks DEFAULT =
      new WriteBufferWaterMarks(32 * 1024, 64 * 1024);

  public WriteBufferWaterMarks {
    if (low < 0 || high < low) {
      throw new GleipnirChannelException("invalid watermarks: low=" + low + " high=" + high);
    }
  }
}
