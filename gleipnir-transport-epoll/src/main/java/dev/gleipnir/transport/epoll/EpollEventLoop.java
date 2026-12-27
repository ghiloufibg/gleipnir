package dev.gleipnir.transport.epoll;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelExecutor;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One thread running {@code epoll_wait}: it dispatches readiness events to the {@link FdHandler}
 * registered for the file descriptor, runs submitted tasks and fires scheduled ones. A write to an
 * {@code eventfd} wakes the thread when another thread submits work.
 */
final class EpollEventLoop implements ChannelExecutor, Runnable {

  /** Receives readiness events of one file descriptor. */
  interface FdHandler {
    void handle(int events);

    /** Releases the resources of the handler; called when the loop shuts down. */
    void closeNow();
  }

  private static final System.Logger LOG = System.getLogger(EpollEventLoop.class.getName());
  private static final int MAX_EVENTS = 256;
  static final int READ_BUFFER_SIZE = 64 * 1024;

  private final Arena arena = Arena.ofShared();
  private final int epollFd;
  private final int wakeFd;
  private final MemorySegment events = arena.allocate((long) MAX_EVENTS * Native.EVENT_SIZE, 8);
  private final MemorySegment ctlEvent = arena.allocate(Native.EVENT_SIZE, 8);
  private final MemorySegment wakeValue = arena.allocate(8, 8);
  private final MemorySegment scratch = arena.allocate(READ_BUFFER_SIZE, 8);
  private final Thread thread;
  private final Map<Integer, FdHandler> handlers = new HashMap<>();
  private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
  private final PriorityQueue<ScheduledTask> scheduled = new PriorityQueue<>();
  private final AtomicBoolean wakeupPending = new AtomicBoolean();
  private final CountDownLatch terminated = new CountDownLatch(1);
  private volatile boolean shuttingDown;
  private volatile boolean closed;
  private long sequence;

  EpollEventLoop(final String name) {
    epollFd = check(Native.epollCreate(), "epoll_create1");
    wakeFd = check(Native.eventfd(), "eventfd");
    register(wakeFd, Native.EPOLLIN);
    thread = new Thread(this, name);
    thread.setDaemon(true);
  }

  void start() {
    thread.start();
  }

  /** A native buffer owned by this loop, valid for the current event only. */
  MemorySegment scratch() {
    return scratch;
  }

  /** Registers or updates the interest of a descriptor. Call on the loop thread. */
  void register(final int fd, final int interest) {
    ctlEvent.set(ValueLayout.JAVA_INT, 0, interest);
    ctlEvent.set(ValueLayout.JAVA_LONG_UNALIGNED, Native.EVENT_DATA_OFFSET, fd);
    final int result = Native.epollCtl(epollFd, Native.EPOLL_CTL_ADD, fd, ctlEvent);
    if (result == -17) { // EEXIST
      check(Native.epollCtl(epollFd, Native.EPOLL_CTL_MOD, fd, ctlEvent), "epoll_ctl(MOD)");
    } else {
      check(result, "epoll_ctl(ADD)");
    }
  }

  void modify(final int fd, final int interest) {
    ctlEvent.set(ValueLayout.JAVA_INT, 0, interest);
    ctlEvent.set(ValueLayout.JAVA_LONG_UNALIGNED, Native.EVENT_DATA_OFFSET, fd);
    check(Native.epollCtl(epollFd, Native.EPOLL_CTL_MOD, fd, ctlEvent), "epoll_ctl(MOD)");
  }

  void deregister(final int fd) {
    Native.epollCtl(epollFd, Native.EPOLL_CTL_DEL, fd, MemorySegment.NULL);
    handlers.remove(fd);
  }

  void attach(final int fd, final FdHandler handler) {
    handlers.put(fd, handler);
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
    wake();
  }

  boolean awaitTermination(final long timeout, final TimeUnit unit) throws InterruptedException {
    return terminated.await(timeout, unit);
  }

  @Override
  public void run() {
    try {
      while (!shuttingDown) {
        final int ready = Native.epollWait(epollFd, events, MAX_EVENTS, timeoutMillis());
        wakeupPending.set(false);
        if (ready < 0 && ready != -Native.EINTR) {
          throw new GleipnirChannelException("epoll_wait failed: " + Native.describe(ready));
        }
        for (int i = 0; i < ready; i++) {
          dispatch(i);
        }
        runDueScheduledTasks();
        runQueuedTasks();
      }
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.ERROR, "epoll event loop crashed", t);
    } finally {
      shutDownChannels();
      terminated.countDown();
    }
  }

  private void dispatch(final int index) {
    final long base = (long) index * Native.EVENT_SIZE;
    final int ready = events.get(ValueLayout.JAVA_INT, base);
    final int fd =
        (int) events.get(ValueLayout.JAVA_LONG_UNALIGNED, base + Native.EVENT_DATA_OFFSET);
    if (fd == wakeFd) {
      Native.read(wakeFd, wakeValue, 8);
      return;
    }
    final FdHandler handler = handlers.get(fd);
    if (handler == null) {
      return;
    }
    try {
      handler.handle(ready);
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.WARNING, "fd handler failed, closing channel", t);
      handler.closeNow();
    }
  }

  private int timeoutMillis() {
    if (!tasks.isEmpty()) {
      return 0;
    }
    ScheduledTask next = scheduled.peek();
    while (next != null && next.cancelled) {
      scheduled.poll();
      next = scheduled.peek();
    }
    if (next == null) {
      return -1;
    }
    final long nanos = next.deadline - System.nanoTime();
    return nanos <= 0
        ? 0
        : (int) Math.min(Integer.MAX_VALUE, TimeUnit.NANOSECONDS.toMillis(nanos) + 1);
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

  private void add(final ScheduledTask task) {
    task.order = sequence++;
    scheduled.add(task);
  }

  private void wakeUpIfNeeded() {
    if (!inExecutor() && wakeupPending.compareAndSet(false, true)) {
      wake();
    }
  }

  private void wake() {
    if (closed) {
      return;
    }
    try (Arena local = Arena.ofConfined()) {
      final MemorySegment one = local.allocate(8, 8);
      one.set(ValueLayout.JAVA_LONG, 0, 1L);
      Native.write(wakeFd, one, 8);
    }
  }

  private void shutDownChannels() {
    for (final FdHandler handler : new ArrayList<>(handlers.values())) {
      try {
        handler.closeNow();
      } catch (final RuntimeException e) {
        LOG.log(System.Logger.Level.DEBUG, "error while closing a channel", e);
      }
    }
    closed = true;
    Native.close(wakeFd);
    Native.close(epollFd);
    arena.close();
  }

  private static int check(final int result, final String what) {
    if (result < 0) {
      throw new GleipnirChannelException(what + " failed: " + Native.describe(result));
    }
    return result;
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
