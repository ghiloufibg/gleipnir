package dev.gleipnir.transport.vthread;

import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelExecutor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Executor shared by all channels of a transport. Tasks run on fresh virtual threads; delays are
 * served by one daemon timer thread. Every caller counts as "in the executor" because the
 * virtual-thread model has no single owner thread per channel.
 */
final class TimerExecutor implements ChannelExecutor {

  private final ScheduledThreadPoolExecutor timer;

  TimerExecutor() {
    timer =
        new ScheduledThreadPoolExecutor(
            1,
            runnable -> {
              final Thread thread = new Thread(runnable, "gleipnir-vthread-timer");
              thread.setDaemon(true);
              return thread;
            });
    timer.setRemoveOnCancelPolicy(true);
  }

  @Override
  public boolean inExecutor() {
    return true;
  }

  @Override
  public void execute(final Runnable command) {
    Thread.startVirtualThread(command);
  }

  @Override
  public Cancellable schedule(final Runnable task, final long delay, final TimeUnit unit) {
    final ScheduledFuture<?> future =
        timer.schedule(() -> Thread.startVirtualThread(task), delay, unit);
    return () -> future.cancel(false);
  }

  void shutdown() {
    timer.shutdownNow();
  }
}
