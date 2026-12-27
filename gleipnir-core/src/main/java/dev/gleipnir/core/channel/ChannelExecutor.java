package dev.gleipnir.core.channel;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/** Runs tasks for one channel: its event loop, or a timer service for virtual threads. */
public interface ChannelExecutor extends Executor {

  /** True if the caller may touch the channel pipeline directly. */
  boolean inExecutor();

  Cancellable schedule(Runnable task, long delay, TimeUnit unit);
}
