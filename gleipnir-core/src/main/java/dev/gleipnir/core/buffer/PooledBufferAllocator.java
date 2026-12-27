package dev.gleipnir.core.buffer;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.ref.Cleaner;
import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Opt-in allocator of reference-counted off-heap buffers, backed by FFM memory segments and grouped
 * in size classes. Released chunks are cleared and cached for reuse.
 *
 * <p>Every buffer must be released exactly once per reference. A buffer that is garbage collected
 * while still referenced is reported as a leak, with the stack trace of its allocation, and its
 * memory is freed. Pooled buffers have a fixed capacity: the size class that fits the request.
 */
public final class PooledBufferAllocator implements BufferAllocator, AutoCloseable {

  /** A buffer that was garbage collected without being released. */
  public record LeakReport(int capacity, Throwable allocationSite) {}

  private static final System.Logger LOG = System.getLogger(PooledBufferAllocator.class.getName());
  private static final Cleaner CLEANER = Cleaner.create();
  private static final int[] SIZE_CLASSES = {256, 1024, 4096, 16 * 1024, 64 * 1024};
  private static final int DEFAULT_MAX_CACHED_PER_CLASS = 256;

  private final ArrayDeque<Chunk>[] caches;
  private final boolean captureAllocationSites;
  private final int maxCachedPerClass;
  private final AtomicLong outstanding = new AtomicLong();
  private final AtomicLong leaked = new AtomicLong();
  private final AtomicLong allocated = new AtomicLong();
  private volatile Consumer<LeakReport> leakListener = report -> {};
  private volatile boolean closed;

  /** A pool that records allocation sites and caches up to 256 chunks per size class. */
  public PooledBufferAllocator() {
    this(true, DEFAULT_MAX_CACHED_PER_CLASS);
  }

  /**
   * @param captureAllocationSites record a stack trace per buffer so leaks can be traced; costs a
   *     little per allocation
   * @param maxCachedPerClass how many released chunks to keep per size class
   */
  @SuppressWarnings("unchecked")
  public PooledBufferAllocator(final boolean captureAllocationSites, final int maxCachedPerClass) {
    this.captureAllocationSites = captureAllocationSites;
    this.maxCachedPerClass = maxCachedPerClass;
    this.caches = new ArrayDeque[SIZE_CLASSES.length];
    for (int i = 0; i < caches.length; i++) {
      caches[i] = new ArrayDeque<>();
    }
  }

  @Override
  public Buffer buffer(final int capacity) {
    final int sizeClass = sizeClassFor(capacity);
    final Chunk chunk = acquire(sizeClass, Math.max(capacity, 1));
    final AtomicInteger count = new AtomicInteger(1);
    final Throwable site = captureAllocationSites ? new Throwable("buffer allocated here") : null;
    final LeakGuard guard = new LeakGuard(count, chunk, this, site);
    final RefCount refCount = new RefCount(count, guard::deallocate);
    guard.cleanable = CLEANER.register(refCount, guard);
    outstanding.incrementAndGet();
    allocated.incrementAndGet();
    final int size = (int) chunk.segment.byteSize();
    return new Buffer(chunk.segment, size, refCount);
  }

  /** Pooled buffers do not grow: the capacity is that of the size class fitting the initial one. */
  @Override
  public Buffer buffer(final int initialCapacity, final int maxCapacity) {
    return buffer(initialCapacity);
  }

  /** Buffers handed out and not yet released or reported as leaked. */
  public long outstandingBuffers() {
    return outstanding.get();
  }

  /** Buffers that were garbage collected without being released. */
  public long leakedBuffers() {
    return leaked.get();
  }

  /** Total buffers handed out since creation. */
  public long totalAllocations() {
    return allocated.get();
  }

  /** Released chunks currently waiting for reuse. */
  public int cachedChunks() {
    int total = 0;
    for (final ArrayDeque<Chunk> cache : caches) {
      synchronized (cache) {
        total += cache.size();
      }
    }
    return total;
  }

  /** Called from the cleaner thread for every leak, in addition to the log entry. */
  public void onLeak(final Consumer<LeakReport> listener) {
    this.leakListener = listener;
  }

  /** Frees cached chunks. Buffers still in use stay valid until released. */
  @Override
  public void close() {
    closed = true;
    for (final ArrayDeque<Chunk> cache : caches) {
      synchronized (cache) {
        cache.forEach(chunk -> chunk.arena.close());
        cache.clear();
      }
    }
  }

  private static int sizeClassFor(final int capacity) {
    for (int i = 0; i < SIZE_CLASSES.length; i++) {
      if (capacity <= SIZE_CLASSES[i]) {
        return i;
      }
    }
    return -1;
  }

  private Chunk acquire(final int sizeClass, final int requested) {
    if (sizeClass >= 0) {
      final ArrayDeque<Chunk> cache = caches[sizeClass];
      synchronized (cache) {
        final Chunk cached = cache.pollLast();
        if (cached != null) {
          return cached;
        }
      }
    }
    final int size = sizeClass >= 0 ? SIZE_CLASSES[sizeClass] : requested;
    final Arena arena = Arena.ofShared();
    return new Chunk(arena, arena.allocate(size, 8), sizeClass);
  }

  private void recycle(final Chunk chunk) {
    chunk.segment.fill((byte) 0);
    if (chunk.sizeClass >= 0 && !closed) {
      final ArrayDeque<Chunk> cache = caches[chunk.sizeClass];
      synchronized (cache) {
        if (cache.size() < maxCachedPerClass) {
          cache.addLast(chunk);
          return;
        }
      }
    }
    chunk.arena.close();
  }

  private record Chunk(Arena arena, MemorySegment segment, int sizeClass) {}

  /**
   * Cleaner action and deallocator of one buffer. It must not reference the buffer or its {@link
   * RefCount}, or the buffer could never be collected.
   */
  private static final class LeakGuard implements Runnable {
    private final AtomicInteger count;
    private final Chunk chunk;
    private final PooledBufferAllocator owner;
    private final Throwable site;
    private volatile Cleaner.Cleanable cleanable;

    LeakGuard(
        final AtomicInteger count,
        final Chunk chunk,
        final PooledBufferAllocator owner,
        final Throwable site) {
      this.count = count;
      this.chunk = chunk;
      this.owner = owner;
      this.site = site;
    }

    void deallocate() {
      owner.recycle(chunk);
      owner.outstanding.decrementAndGet();
      cleanable.clean();
    }

    @Override
    public void run() {
      if (count.get() <= 0) {
        return;
      }
      owner.leaked.incrementAndGet();
      owner.outstanding.decrementAndGet();
      final LeakReport report = new LeakReport((int) chunk.segment.byteSize(), site);
      LOG.log(
          System.Logger.Level.ERROR,
          "pooled buffer of "
              + report.capacity()
              + " bytes was garbage collected without being released"
              + (site == null ? " (allocation site not captured)" : ", allocated at:"),
          site);
      try {
        owner.leakListener.accept(report);
      } finally {
        chunk.arena.close();
      }
    }
  }
}
