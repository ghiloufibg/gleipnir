package dev.gleipnir.core.buffer;

import dev.gleipnir.core.GleipnirBufferException;
import java.util.concurrent.atomic.AtomicInteger;

/** Reference count shared by a pooled buffer and all of its slices. */
final class RefCount {

  private final AtomicInteger count;
  private final Runnable deallocator;

  /**
   * @param count starts at 1; shared with the leak detector, which must not reference this object
   * @param deallocator runs once, when the count drops to zero
   */
  RefCount(final AtomicInteger count, final Runnable deallocator) {
    this.count = count;
    this.deallocator = deallocator;
  }

  int get() {
    return count.get();
  }

  void retain() {
    int current;
    do {
      current = count.get();
      if (current <= 0) {
        throw new GleipnirBufferException("retain on a released buffer");
      }
    } while (!count.compareAndSet(current, current + 1));
  }

  boolean release() {
    int current;
    do {
      current = count.get();
      if (current <= 0) {
        throw new GleipnirBufferException("buffer released more times than retained");
      }
    } while (!count.compareAndSet(current, current - 1));
    if (current == 1) {
      deallocator.run();
      return true;
    }
    return false;
  }
}
