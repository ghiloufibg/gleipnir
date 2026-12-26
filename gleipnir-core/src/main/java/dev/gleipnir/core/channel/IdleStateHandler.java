package dev.gleipnir.core.channel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Fires an {@link IdleStateEvent} when nothing was read, written, or both for the configured time.
 * A zero timeout disables that check. After firing, the event repeats once per timeout while the
 * channel stays idle.
 *
 * <p>On the virtual-thread transport events are fired from a timer thread, not the connection
 * thread.
 */
public final class IdleStateHandler implements ChannelHandler {

  private final long readNanos;
  private final long writeNanos;
  private final long allNanos;
  private final List<Watch> watches = new ArrayList<>();
  private volatile long lastRead;
  private volatile long lastWrite;
  private boolean started;

  public IdleStateHandler(final Duration read, final Duration write, final Duration all) {
    readNanos = read.toNanos();
    writeNanos = write.toNanos();
    allNanos = all.toNanos();
  }

  @Override
  public void handlerAdded(final ChannelContext ctx) {
    if (ctx.channel().isActive()) {
      start(ctx);
    }
  }

  @Override
  public void handlerRemoved(final ChannelContext ctx) {
    stop();
  }

  @Override
  public void channelActive(final ChannelContext ctx) {
    start(ctx);
    ctx.fireChannelActive();
  }

  @Override
  public void channelInactive(final ChannelContext ctx) {
    stop();
    ctx.fireChannelInactive();
  }

  @Override
  public void channelRead(final ChannelContext ctx, final Object msg) {
    lastRead = System.nanoTime();
    ctx.fireChannelRead(msg);
  }

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    lastWrite = System.nanoTime();
    ctx.write(msg);
  }

  private synchronized void start(final ChannelContext ctx) {
    if (started) {
      return;
    }
    started = true;
    final long now = System.nanoTime();
    lastRead = now;
    lastWrite = now;
    watch(ctx, readNanos, IdleState.READER_IDLE, () -> lastRead);
    watch(ctx, writeNanos, IdleState.WRITER_IDLE, () -> lastWrite);
    watch(ctx, allNanos, IdleState.ALL_IDLE, () -> Math.max(lastRead, lastWrite));
  }

  private synchronized void stop() {
    started = false;
    watches.forEach(Watch::cancel);
    watches.clear();
  }

  private void watch(
      final ChannelContext ctx,
      final long timeoutNanos,
      final IdleState state,
      final LongSupplier lastActivity) {
    if (timeoutNanos > 0) {
      final Watch watch = new Watch(ctx, timeoutNanos, state, lastActivity);
      watches.add(watch);
      watch.schedule(timeoutNanos);
    }
  }

  private final class Watch implements Runnable {
    private final ChannelContext ctx;
    private final long timeoutNanos;
    private final IdleState state;
    private final LongSupplier lastActivity;
    private Cancellable pending;
    private boolean cancelled;

    Watch(
        final ChannelContext ctx,
        final long timeoutNanos,
        final IdleState state,
        final LongSupplier lastActivity) {
      this.ctx = ctx;
      this.timeoutNanos = timeoutNanos;
      this.state = state;
      this.lastActivity = lastActivity;
    }

    @Override
    public void run() {
      final long remaining = timeoutNanos - (System.nanoTime() - lastActivity.getAsLong());
      if (remaining > 0) {
        schedule(remaining);
        return;
      }
      schedule(timeoutNanos);
      ctx.fireUserEventTriggered(new IdleStateEvent(state));
    }

    synchronized void schedule(final long delayNanos) {
      if (!cancelled) {
        pending = ctx.channel().executor().schedule(this, delayNanos, TimeUnit.NANOSECONDS);
      }
    }

    synchronized void cancel() {
      cancelled = true;
      if (pending != null) {
        pending.cancel();
      }
    }
  }
}
