package dev.gleipnir.core.buffer;

/** Source of buffers for a channel. */
public interface BufferAllocator {

  /** Unpooled, garbage-collected heap buffers. The default. */
  BufferAllocator HEAP =
      new BufferAllocator() {
        @Override
        public Buffer buffer(final int capacity) {
          return Buffer.heap(capacity);
        }

        @Override
        public Buffer buffer(final int initialCapacity, final int maxCapacity) {
          return Buffer.heap(initialCapacity, maxCapacity);
        }
      };

  /** A buffer holding at least {@code capacity} bytes. */
  Buffer buffer(int capacity);

  /**
   * A buffer that starts with {@code initialCapacity} and may grow up to {@code maxCapacity} if the
   * allocator supports growth; pooled buffers have a fixed capacity of at least {@code
   * initialCapacity}.
   */
  Buffer buffer(int initialCapacity, int maxCapacity);
}
