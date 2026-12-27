package dev.gleipnir.core.testing;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.buffer.BufferAllocator;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelExecutor;
import dev.gleipnir.core.channel.ChannelHandler;
import java.net.SocketAddress;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * An in-memory channel for testing handlers and codecs without sockets. Inbound messages that leave
 * the last handler, outbound buffers that reach the transport, user events and exceptions are all
 * recorded.
 *
 * <p>Calls run inline on the caller thread; scheduled tasks (idle timeouts) run on a daemon timer
 * thread.
 */
public final class EmbeddedChannel extends AbstractChannel {

  private static final ScheduledExecutorService TIMER =
      Executors.newSingleThreadScheduledExecutor(
          runnable -> {
            final Thread thread = new Thread(runnable, "gleipnir-embedded-timer");
            thread.setDaemon(true);
            return thread;
          });

  private final Queue<Object> inbound = new ConcurrentLinkedQueue<>();
  private final Queue<Buffer> outbound = new ConcurrentLinkedQueue<>();
  private final Queue<Object> userEvents = new ConcurrentLinkedQueue<>();
  private final Queue<Throwable> exceptions = new ConcurrentLinkedQueue<>();
  private volatile boolean flushed;

  public EmbeddedChannel(final ChannelHandler... handlers) {
    this(BufferAllocator.HEAP, handlers);
  }

  public EmbeddedChannel(final BufferAllocator allocator, final ChannelHandler... handlers) {
    super(allocator, new InlineExecutor());
    for (final ChannelHandler handler : handlers) {
      pipeline().addLast(handler);
    }
    pipeline().addLast(new Recorder());
    fireChannelActive();
  }

  /** Feeds messages into the head of the pipeline as if they had arrived from the network. */
  public EmbeddedChannel writeInbound(final Object... messages) {
    for (final Object message : messages) {
      fireChannelRead(message);
    }
    return this;
  }

  /** Simulates the peer closing the connection. */
  public EmbeddedChannel disconnect() {
    fireChannelInactive();
    return this;
  }

  public Object readInbound() {
    return inbound.poll();
  }

  public Buffer readOutbound() {
    return outbound.poll();
  }

  public Collection<Object> inboundMessages() {
    return inbound;
  }

  public Collection<Buffer> outboundBuffers() {
    return outbound;
  }

  public Collection<Object> userEvents() {
    return userEvents;
  }

  public Collection<Throwable> exceptions() {
    return exceptions;
  }

  public boolean wasFlushed() {
    return flushed;
  }

  @Override
  public SocketAddress remoteAddress() {
    return null;
  }

  @Override
  public SocketAddress localAddress() {
    return null;
  }

  @Override
  protected void doWrite(final Buffer buffer) {
    outbound.add(buffer);
  }

  @Override
  protected void doFlush() {
    flushed = true;
  }

  @Override
  protected void doClose() {
    fireChannelInactive();
  }

  private final class Recorder implements ChannelHandler {

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      inbound.add(msg);
    }

    @Override
    public void userEventTriggered(final ChannelContext ctx, final Object event) {
      userEvents.add(event);
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      exceptions.add(cause);
    }
  }

  private static final class InlineExecutor implements ChannelExecutor {

    @Override
    public boolean inExecutor() {
      return true;
    }

    @Override
    public void execute(final Runnable command) {
      command.run();
    }

    @Override
    public Cancellable schedule(final Runnable task, final long delay, final TimeUnit unit) {
      final var future = TIMER.schedule(task, delay, unit);
      return () -> future.cancel(false);
    }
  }
}
