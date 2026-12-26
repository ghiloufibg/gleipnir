package dev.gleipnir.transport.nio;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelExecutor;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One thread running a {@link Selector}: it waits for I/O readiness, dispatches ready keys to their
 * {@link KeyHandler}, runs submitted tasks and fires scheduled ones. All channels registered with a
 * loop are touched only by its thread, so their pipelines need no locking.
 */
final class EventLoop implements ChannelExecutor, Runnable {

  /** Receives readiness events for a registered channel. */
  interface KeyHandler {
    void handle(SelectionKey key);

    /** Releases the resources of the channel; called when the loop shuts down. */
    void closeNow();
  }

  private static final System.Logger LOG = System.getLogger(EventLoop.class.getName());
  private static final int MAX_READ_BUFFER = 64 * 1024;

  private final Selector selector;
  private final Thread thread;
  private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
  private final PriorityQueue<ScheduledTask> scheduled = new PriorityQueue<>();
  private final AtomicBoolean wakeupPending = new AtomicBoolean();
  private final ByteBuffer readBuffer = ByteBuffer.allocateDirect(MAX_READ_BUFFER);
  private final CountDownLatch terminated = new CountDownLatch(1);
  private volatile boolean shuttingDown;
  private long sequence;

  EventLoop(final String name) {
    try {
      selector = Selector.open();
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot open selector", e);
    }
    thread = new Thread(this, name);
    thread.setDaemon(true);
  }

  void start() {
    thread.start();
  }

  Selector selector() {
    return selector;
  }

  /** The shared, cleared read buffer limited to {@code size} bytes. Valid for one read only. */
  ByteBuffer readBuffer(final int size) {
    readBuffer.clear();
    readBuffer.limit(Math.min(size, MAX_READ_BUFFER));
    return readBuffer;
  }

  @Override
  public boolean inExecutor() {
    return Thread.currentThread() == thread;
  }

  @Override
  public void execute(final Runnable task) {
    tasks.add(task);
    wakeUpIfNeeded();
  }

  @Override
  public Cancellable schedule(final Runnable task, final long delay, final TimeUnit unit) {
    final ScheduledTask scheduledTask =
        new ScheduledTask(task, System.nanoTime() + unit.toNanos(delay));
    if (inExecutor()) {
      add(scheduledTask);
    } else {
      execute(() -> add(scheduledTask));
    }
    return scheduledTask::cancel;
  }

  void shutdown() {
    shuttingDown = true;
    selector.wakeup();
  }

  boolean awaitTermination(final long timeout, final TimeUnit unit) throws InterruptedException {
    return terminated.await(timeout, unit);
  }

  @Override
  public void run() {
    try {
      while (!shuttingDown) {
        select();
        processReadyKeys();
        runDueScheduledTasks();
        runQueuedTasks();
      }
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.ERROR, "event loop crashed", t);
    } finally {
      shutDownChannels();
      terminated.countDown();
    }
  }

  private void select() throws IOException {
    wakeupPending.set(false);
    if (!tasks.isEmpty()) {
      selector.selectNow();
      return;
    }
    final long delayNanos = nanosUntilNextScheduledTask();
    if (delayNanos == Long.MAX_VALUE) {
      selector.select();
    } else if (delayNanos <= 0) {
      selector.selectNow();
    } else {
      selector.select(TimeUnit.NANOSECONDS.toMillis(delayNanos) + 1);
    }
  }

  private void processReadyKeys() {
    final Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
    while (keys.hasNext()) {
      final SelectionKey key = keys.next();
      keys.remove();
      final KeyHandler handler = (KeyHandler) key.attachment();
      try {
        handler.handle(key);
      } catch (final Throwable t) {
        LOG.log(System.Logger.Level.WARNING, "key handler failed, closing channel", t);
        handler.closeNow();
      }
    }
  }

  private void runDueScheduledTasks() {
    final long now = System.nanoTime();
    ScheduledTask next;
    while ((next = scheduled.peek()) != null && next.deadline - now <= 0) {
      scheduled.poll();
      if (!next.cancelled) {
        runSafely(next.task);
      }
    }
  }

  private void runQueuedTasks() {
    int remaining = tasks.size();
    Runnable task;
    while (remaining-- > 0 && (task = tasks.poll()) != null) {
      runSafely(task);
    }
  }

  private void runSafely(final Runnable task) {
    try {
      task.run();
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.WARNING, "task failed", t);
    }
  }

  private long nanosUntilNextScheduledTask() {
    ScheduledTask next = scheduled.peek();
    while (next != null && next.cancelled) {
      scheduled.poll();
      next = scheduled.peek();
    }
    return next == null ? Long.MAX_VALUE : next.deadline - System.nanoTime();
  }

  private void add(final ScheduledTask task) {
    task.order = sequence++;
    scheduled.add(task);
  }

  private void wakeUpIfNeeded() {
    if (!inExecutor() && wakeupPending.compareAndSet(false, true)) {
      selector.wakeup();
    }
  }

  private void shutDownChannels() {
    try {
      for (final SelectionKey key : new ArrayList<>(selector.keys())) {
        if (key.attachment() instanceof KeyHandler handler) {
          handler.closeNow();
        }
      }
      selector.close();
    } catch (final IOException | RuntimeException e) {
      LOG.log(System.Logger.Level.DEBUG, "error while closing the selector", e);
    }
  }

  private static final class ScheduledTask implements Comparable<ScheduledTask> {
    private final Runnable task;
    private final long deadline;
    private long order;
    private volatile boolean cancelled;

    ScheduledTask(final Runnable task, final long deadline) {
      this.task = task;
      this.deadline = deadline;
    }

    void cancel() {
      cancelled = true;
    }

    @Override
    public int compareTo(final ScheduledTask other) {
      final int byDeadline = Long.compare(deadline, other.deadline);
      return byDeadline != 0 ? byDeadline : Long.compare(order, other.order);
    }
  }
}
