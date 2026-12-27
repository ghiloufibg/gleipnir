package dev.gleipnir.transport.linux;

import dev.gleipnir.core.GleipnirChannelException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;

/**
 * One {@code io_uring} instance: the submission and completion rings mapped from the kernel and the
 * system calls that hand work over. Not thread safe; the owning event loop is the only user.
 *
 * <p>The ring indices are shared with the kernel, so the producer side publishes with a release
 * store and the consumer side reads with an acquire load.
 */
final class IoUring {

  static final int OP_READ = 22;
  static final int OP_ACCEPT = 13;
  static final int OP_CONNECT = 16;
  static final int OP_SENDMSG = 9;
  static final int OP_RECVMSG = 10;
  static final int OP_SEND = 26;
  static final int OP_RECV = 27;

  static final int SQE_SIZE = 64;
  private static final int CQE_SIZE = 16;
  private static final int FEAT_SINGLE_MMAP = 1;
  private static final int FEAT_EXT_ARG = 1 << 8;
  private static final int ENTER_GETEVENTS = 1;
  private static final int ENTER_EXT_ARG = 1 << 3;
  private static final long OFF_SQ_RING = 0L;
  private static final long OFF_CQ_RING = 0x8000000L;
  private static final long OFF_SQES = 0x10000000L;

  private static final VarHandle INT = ValueLayout.JAVA_INT.varHandle();

  /** Receives one completion: the {@code user_data} of the submission and its result. */
  interface Completions {
    void complete(long userData, int result);
  }

  private final int ringFd;
  private final Arena arena = Arena.ofShared();
  private final MemorySegment sqRing;
  private final MemorySegment cqRing;
  private final MemorySegment sqes;
  private final int sqEntries;
  private final int sqMask;
  private final int cqMask;
  private final long sqHead;
  private final long sqTail;
  private final long sqArray;
  private final long cqHead;
  private final long cqTail;
  private final long cqes;
  private final MemorySegment timeoutArgument = arena.allocate(24 + 16, 8);
  private int localSqTail;
  private int pending;
  private boolean closed;

  IoUring(final int entries) {
    final MemorySegment params = arena.allocate(120, 8);
    ringFd = Native.ioUringSetup(entries, params);
    if (ringFd < 0) {
      throw new GleipnirChannelException("io_uring_setup failed: " + Native.describe(ringFd));
    }
    final int features = params.get(ValueLayout.JAVA_INT, 20);
    if ((features & FEAT_SINGLE_MMAP) == 0 || (features & FEAT_EXT_ARG) == 0) {
      Native.close(ringFd);
      throw new GleipnirChannelException(
          "the kernel's io_uring lacks features this transport needs");
    }
    sqEntries = params.get(ValueLayout.JAVA_INT, 0);
    final int cqEntries = params.get(ValueLayout.JAVA_INT, 4);
    sqHead = params.get(ValueLayout.JAVA_INT, 40);
    sqTail = params.get(ValueLayout.JAVA_INT, 44);
    final long sqMaskOffset = params.get(ValueLayout.JAVA_INT, 48);
    sqArray = params.get(ValueLayout.JAVA_INT, 64);
    cqHead = params.get(ValueLayout.JAVA_INT, 80);
    cqTail = params.get(ValueLayout.JAVA_INT, 84);
    final long cqMaskOffset = params.get(ValueLayout.JAVA_INT, 88);
    cqes = params.get(ValueLayout.JAVA_INT, 100);
    final long ringSize = Math.max(sqArray + sqEntries * 4L, cqes + (long) cqEntries * CQE_SIZE);
    sqRing = Native.mmap(ringSize, ringFd, OFF_SQ_RING);
    cqRing = sqRing;
    sqes = Native.mmap((long) sqEntries * SQE_SIZE, ringFd, OFF_SQES);
    sqMask = sqRing.get(ValueLayout.JAVA_INT, sqMaskOffset);
    cqMask = cqRing.get(ValueLayout.JAVA_INT, cqMaskOffset);
    localSqTail = (int) INT.getAcquire(sqRing, sqTail);
    for (int i = 0; i < sqEntries; i++) {
      sqRing.set(ValueLayout.JAVA_INT, sqArray + i * 4L, i);
    }
  }

  /** A zeroed submission entry ready to be filled in; submits first if the ring is full. */
  MemorySegment nextSqe() {
    if (localSqTail - (int) INT.getAcquire(sqRing, sqHead) >= sqEntries) {
      submitAndWait(0, 0);
    }
    final MemorySegment sqe = sqes.asSlice((long) (localSqTail & sqMask) * SQE_SIZE, SQE_SIZE);
    sqe.fill((byte) 0);
    localSqTail++;
    pending++;
    return sqe;
  }

  /**
   * Hands pending submissions to the kernel and waits for completions.
   *
   * @param minComplete how many completions to wait for; 0 only submits
   * @param timeoutNanos longest wait, or a negative value to wait without limit
   * @return 0, or {@code -errno} for a failure other than a timeout or an interrupt
   */
  int submitAndWait(final int minComplete, final long timeoutNanos) {
    INT.setRelease(sqRing, sqTail, localSqTail);
    final int toSubmit = pending;
    pending = 0;
    int flags = minComplete > 0 ? ENTER_GETEVENTS : 0;
    MemorySegment argument = MemorySegment.NULL;
    long argumentSize = 0;
    if (minComplete > 0 && timeoutNanos >= 0) {
      timeoutArgument.fill((byte) 0);
      timeoutArgument.set(ValueLayout.JAVA_LONG, 24, timeoutNanos / 1_000_000_000L);
      timeoutArgument.set(ValueLayout.JAVA_LONG, 32, timeoutNanos % 1_000_000_000L);
      timeoutArgument.set(ValueLayout.JAVA_LONG, 16, timeoutArgument.address() + 24);
      flags |= ENTER_EXT_ARG;
      argument = timeoutArgument;
      argumentSize = 24;
    }
    int remaining = toSubmit;
    while (true) {
      final int result =
          Native.ioUringEnter(ringFd, remaining, minComplete, flags, argument, argumentSize);
      if (result >= 0) {
        remaining -= result;
        if (remaining <= 0 || minComplete > 0) {
          if (remaining > 0) {
            pending += remaining;
          }
          return 0;
        }
        continue;
      }
      if (result == -Native.EINTR) {
        continue;
      }
      pending += remaining;
      if (result == -62 /* ETIME */ || result == -Native.EAGAIN || result == -16 /* EBUSY */) {
        return 0;
      }
      return result;
    }
  }

  /** Passes every available completion to {@code consumer} and returns how many there were. */
  int drain(final Completions consumer) {
    int head = (int) INT.getAcquire(cqRing, cqHead);
    final int tail = (int) INT.getAcquire(cqRing, cqTail);
    int count = 0;
    while (head != tail) {
      final long base = cqes + (long) (head & cqMask) * CQE_SIZE;
      final long userData = cqRing.get(ValueLayout.JAVA_LONG, base);
      final int result = cqRing.get(ValueLayout.JAVA_INT, base + 8);
      head++;
      INT.setRelease(cqRing, cqHead, head);
      consumer.complete(userData, result);
      count++;
    }
    return count;
  }

  void close() {
    if (closed) {
      return;
    }
    closed = true;
    Native.munmap(sqes);
    Native.munmap(sqRing);
    Native.close(ringFd);
    arena.close();
  }

  // ---- submission entry fields ---------------------------------------------------------------

  static void opcode(final MemorySegment sqe, final int opcode) {
    sqe.set(ValueLayout.JAVA_BYTE, 0, (byte) opcode);
  }

  static void fd(final MemorySegment sqe, final int fd) {
    sqe.set(ValueLayout.JAVA_INT, 4, fd);
  }

  /** The second address or offset field. */
  static void offset(final MemorySegment sqe, final long value) {
    sqe.set(ValueLayout.JAVA_LONG, 8, value);
  }

  static void address(final MemorySegment sqe, final long value) {
    sqe.set(ValueLayout.JAVA_LONG, 16, value);
  }

  static void length(final MemorySegment sqe, final int value) {
    sqe.set(ValueLayout.JAVA_INT, 24, value);
  }

  /** The operation-specific flags such as message flags or accept flags. */
  static void opFlags(final MemorySegment sqe, final int value) {
    sqe.set(ValueLayout.JAVA_INT, 28, value);
  }

  static void userData(final MemorySegment sqe, final long value) {
    sqe.set(ValueLayout.JAVA_LONG, 32, value);
  }
}
