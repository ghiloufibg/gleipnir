package dev.gleipnir.core.channel;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.BufferAllocator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Transport-independent channel plumbing. A transport implements the three {@code do*} operations
 * and drives the inbound side through the protected {@code fire*} methods.
 *
 * <p>Calls to the {@link Channel} methods from a thread outside the channel executor are marshalled
 * onto it, so the pipeline runs on one thread on the event-loop transport.
 */
public abstract class AbstractChannel implements Channel {

  private static final System.Logger LOG = System.getLogger(AbstractChannel.class.getName());

  private final DefaultChannelPipeline pipeline = new DefaultChannelPipeline(this);
  private final ConcurrentMap<AttributeKey<?>, Object> attributes = new ConcurrentHashMap<>();
  private final CompletableFuture<Void> closeFuture = new CompletableFuture<>();
  private final AtomicBoolean inactiveFired = new AtomicBoolean();
  private final BufferAllocator allocator;
  private final ChannelExecutor executor;
  private volatile boolean active;
  private volatile boolean writable = true;

  protected AbstractChannel(final BufferAllocator allocator, final ChannelExecutor executor) {
    this.allocator = allocator;
    this.executor = executor;
  }

  /** Hands the buffer to the transport, which takes ownership and releases it when done. */
  protected abstract void doWrite(Buffer buffer);

  protected abstract void doFlush();

  /**
   * Sends one datagram. Transports that support UDP override this; the default rejects it and
   * releases the payload.
   */
  protected void doWriteDatagram(final Datagram datagram) {
    datagram.content().release();
    throw new GleipnirChannelException("this channel does not carry datagrams");
  }

  /** Closes the connection. Must be idempotent. */
  protected abstract void doClose();

  @Override
  public final ChannelPipeline pipeline() {
    return pipeline;
  }

  @Override
  public final BufferAllocator alloc() {
    return allocator;
  }

  @Override
  public final ChannelExecutor executor() {
    return executor;
  }

  @Override
  public final boolean isActive() {
    return active;
  }

  @Override
  public final boolean isWritable() {
    return writable;
  }

  @Override
  @SuppressWarnings("unchecked")
  public final <T> T attr(final AttributeKey<T> key) {
    return (T) attributes.get(key);
  }

  @Override
  public final <T> void attr(final AttributeKey<T> key, final T value) {
    if (value == null) {
      attributes.remove(key);
    } else {
      attributes.put(key, value);
    }
  }

  @Override
  public final Channel write(final Object msg) {
    requireActive(msg);
    run(() -> pipeline.write(msg));
    return this;
  }

  @Override
  public final Channel flush() {
    run(pipeline::flush);
    return this;
  }

  @Override
  public final Channel writeAndFlush(final Object msg) {
    requireActive(msg);
    run(
        () -> {
          pipeline.write(msg);
          pipeline.flush();
        });
    return this;
  }

  @Override
  public final Channel close() {
    run(pipeline::close);
    return this;
  }

  @Override
  public final CompletableFuture<Void> closeFuture() {
    return closeFuture;
  }

  /** Delivers a user event, for example {@link ShutdownEvent}, on the channel executor. */
  public final void fireUserEventTriggered(final Object event) {
    if (!active) {
      return;
    }
    run(() -> pipeline.fireUserEventTriggered(event));
  }

  /** Marks the channel active and notifies the pipeline. Call after the initializer ran. */
  protected final void fireChannelActive() {
    active = true;
    pipeline.fireChannelActive();
  }

  /** Marks the channel inactive and notifies the pipeline, once. */
  protected final void fireChannelInactive() {
    if (inactiveFired.compareAndSet(false, true)) {
      active = false;
      try {
        pipeline.fireChannelInactive();
      } finally {
        closeFuture.complete(null);
      }
    }
  }

  protected final void fireChannelRead(final Object message) {
    pipeline.fireChannelRead(message);
  }

  protected final void fireExceptionCaught(final Throwable cause) {
    pipeline.fireExceptionCaught(cause);
  }

  /** Updates writability and notifies the pipeline if it changed. */
  protected final void setWritable(final boolean value) {
    if (writable != value) {
      writable = value;
      pipeline.fireChannelWritabilityChanged();
    }
  }

  private void requireActive(final Object msg) {
    if (!active) {
      if (msg instanceof Buffer buffer) {
        buffer.release();
      }
      throw new GleipnirChannelException("write to closed channel");
    }
  }

  private void run(final Runnable task) {
    if (executor.inExecutor()) {
      task.run();
      return;
    }
    executor.execute(
        () -> {
          try {
            task.run();
          } catch (final Throwable t) {
            LOG.log(System.Logger.Level.DEBUG, "task on channel executor failed", t);
            pipeline.fireExceptionCaught(t);
          }
        });
  }
}
