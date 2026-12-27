package dev.gleipnir.transport.linux;

import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelExecutor;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One thread driving an {@code io_uring}: operations are submitted as entries of the submission
 * ring, and the thread sleeps in {@code io_uring_enter} until the kernel posts completions. A read
 * of an {@code eventfd} that is always in flight wakes the thread when other threads submit tasks.
 *
 * <p>An operation's buffers must stay valid until its completion arrives, so a resource that closes
 * while operations are in flight keeps its memory until the last of them completes.
 */
final class IoUringEventLoop implements ChannelExecutor, Runnable {

  /** Receives the result of one submitted operation: a byte count or descriptor, or -errno. */
  interface Completion {
    void complete(int result);
  }

  /** Something the loop must close when it shuts down. */
  interface Resource {
    void closeNow();
  }

  private static final System.Logger LOG = System.getLogger(IoUringEventLoop.class.getName());
  private static final int RING_ENTRIES = 512;
  private static final long WAKE_ID = 0;
  private static final int OP_ASYNC_CANCEL = 14;

  private final IoUring ring = new IoUring(RING_ENTRIES);
  private final Arena arena = Arena.ofShared();
  private final int wakeFd = Native.eventfdBlocking();
  private final MemorySegment wakeBuffer = arena.allocate(8, 8);
  private final Thread thread;
  private final Map<Long, Completion> operations = new HashMap<>();
  private final Set<Resource> resources = new HashSet<>();
  private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
  private final PriorityQueue<ScheduledTask> scheduled = new PriorityQueue<>();
  private final AtomicBoolean wakeupPending = new AtomicBoolean();
  private final CountDownLatch terminated = new CountDownLatch(1);
  private volatile boolean shuttingDown;
  private volatile boolean closed;
  private long sequence;
  private long nextId = 1;

  IoUringEventLoop(final String name) {
    thread = new Thread(this, name);
    thread.setDaemon(true);
  }

  void start() {
    thread.start();
  }

  void track(final Resource resource) {
    resources.add(resource);
  }

  void untrack(final Resource resource) {
    resources.remove(resource);
  }

  // ---- submissions: call on the loop thread --------------------------------------------------

  long recv(final int fd, final MemorySegment buffer, final int length, final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_RECV);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, buffer.address());
    IoUring.length(sqe, length);
    return register(sqe, c);
  }

  long send(final int fd, final MemorySegment buffer, final int length, final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_SEND);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, buffer.address());
    IoUring.length(sqe, length);
    IoUring.opFlags(sqe, Native.MSG_NOSIGNAL);
    return register(sqe, c);
  }

  long accept(
      final int fd,
      final MemorySegment address,
      final MemorySegment addressLength,
      final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_ACCEPT);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, address.address());
    IoUring.offset(sqe, addressLength.address());
    IoUring.opFlags(sqe, Native.SOCK_CLOEXEC);
    return register(sqe, c);
  }

  long connect(final int fd, final MemorySegment address, final int length, final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_CONNECT);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, address.address());
    IoUring.offset(sqe, length);
    return register(sqe, c);
  }

  long recvmsg(final int fd, final MemorySegment header, final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_RECVMSG);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, header.address());
    IoUring.length(sqe, 1);
    return register(sqe, c);
  }

  long sendmsg(final int fd, final MemorySegment header, final Completion c) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_SENDMSG);
    IoUring.fd(sqe, fd);
    IoUring.address(sqe, header.address());
    IoUring.length(sqe, 1);
    IoUring.opFlags(sqe, Native.MSG_NOSIGNAL);
    return register(sqe, c);
  }

  /** Asks the kernel to abandon an operation; it then completes with {@code -ECANCELED}. */
  void cancel(final long operationId) {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, OP_ASYNC_CANCEL);
    IoUring.fd(sqe, -1);
    IoUring.address(sqe, operationId);
    register(sqe, result -> {});
  }

  private long register(final MemorySegment sqe, final Completion c) {
    final long id = nextId++;
    IoUring.userData(sqe, id);
    operations.put(id, c);
    return id;
  }

  private void armWake() {
    final MemorySegment sqe = ring.nextSqe();
    IoUring.opcode(sqe, IoUring.OP_READ);
    IoUring.fd(sqe, wakeFd);
    IoUring.address(sqe, wakeBuffer.address());
    IoUring.length(sqe, 8);
    IoUring.userData(sqe, WAKE_ID);
  }

  // ---- ChannelExecutor -----------------------------------------------------------------------

  @Override
  public boolean inExecutor() {
    return Thread.currentThread() == thread;
  }

  @Override
  public void execute(final Runnable task) {
    tasks.add(task);
    if (!inExecutor() && wakeupPending.compareAndSet(false, true)) {
      wake();
    }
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

  // ---- the loop ------------------------------------------------------------------------------

  @Override
  public void run() {
    try {
      armWake();
      while (!shuttingDown) {
        runDueScheduledTasks();
        runQueuedTasks();
        final long timeout = tasks.isEmpty() ? nanosUntilNextScheduledTask() : 0;
        final int failure = ring.submitAndWait(timeout == 0 ? 0 : 1, timeout);
        if (failure < 0) {
          LOG.log(
              System.Logger.Level.ERROR, "io_uring_enter failed: {0}", Native.describe(failure));
          break;
        }
        wakeupPending.set(false);
        ring.drain(this::complete);
      }
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.ERROR, "io_uring event loop crashed", t);
    } finally {
      closeEverything();
      terminated.countDown();
    }
  }

  private void complete(final long id, final int result) {
    if (id == WAKE_ID) {
      if (!shuttingDown) {
        armWake();
      }
      return;
    }
    final Completion completion = operations.remove(id);
    if (completion == null) {
      return;
    }
    try {
      completion.complete(result);
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.WARNING, "completion handler failed", t);
    }
  }

  private void closeEverything() {
    shuttingDown = true;
    wake();
    for (final Resource resource : new ArrayList<>(resources)) {
      try {
        resource.closeNow();
      } catch (final RuntimeException e) {
        LOG.log(System.Logger.Level.DEBUG, "error while closing a resource", e);
      }
    }
    // Let the kernel finish with every buffer before the memory goes away.
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (!operations.isEmpty() && System.nanoTime() < deadline) {
      if (ring.submitAndWait(1, TimeUnit.MILLISECONDS.toNanos(50)) < 0) {
        break;
      }
      ring.drain(this::complete);
    }
    closed = true;
    Native.close(wakeFd);
    if (operations.isEmpty()) {
      ring.close();
      arena.close();
    } else {
      LOG.log(
          System.Logger.Level.WARNING,
          "{0} io_uring operations did not complete; their memory is left mapped",
          operations.size());
    }
  }

  private long nanosUntilNextScheduledTask() {
    ScheduledTask next = scheduled.peek();
    while (next != null && next.cancelled) {
      scheduled.poll();
      next = scheduled.peek();
    }
    if (next == null) {
      return -1;
    }
    return Math.max(1, next.deadline - System.nanoTime());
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
