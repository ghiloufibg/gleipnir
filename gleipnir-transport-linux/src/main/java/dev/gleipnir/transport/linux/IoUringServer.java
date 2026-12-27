package dev.gleipnir.transport.linux;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.core.channel.TransportConfig;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/** Accepts on one loop and hands each connection to the next loop of the group. */
final class IoUringServer implements Server, IoUringEventLoop.Resource {

  private static final System.Logger LOG = System.getLogger(IoUringServer.class.getName());
  private static final long POLL_MILLIS = 10;

  private final int fd;
  private final SocketAddress boundAddress;
  private final Supplier<IoUringEventLoop> loops;
  private final IoUringEventLoop acceptLoop;
  private final TransportConfig config;
  private final ChannelInitializer initializer;
  private final Arena arena = Arena.ofShared();
  private final MemorySegment peerAddress = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
  private final MemorySegment peerLength = arena.allocate(4);
  private final CompletableFuture<Void> listenerClosed = new CompletableFuture<>();
  private final Set<IoUringChannel> channels = ConcurrentHashMap.newKeySet();
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicLong rejected = new AtomicLong();
  private volatile boolean accepting = true;
  private boolean closing;
  private boolean acceptInFlight;

  IoUringServer(
      final SocketAddress address,
      final Supplier<IoUringEventLoop> loops,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    this.loops = loops;
    this.config = config;
    this.initializer = initializer;
    this.acceptLoop = loops.get();
    fd = Native.socketBlocking(Native.domainOf(address), Native.SOCK_STREAM);
    if (fd < 0) {
      throw new GleipnirChannelException("cannot create socket: " + Native.describe(fd));
    }
    try (Arena temporary = Arena.ofConfined()) {
      Native.setIntOption(fd, Native.SOL_SOCKET, Native.SO_REUSEADDR, 1);
      final MemorySegment storage = temporary.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final int length = Native.encode(address, storage);
      final int bound = Native.bind(fd, storage, length);
      if (bound < 0) {
        throw new GleipnirChannelException(
            "cannot bind " + address + ": " + Native.describe(bound));
      }
      final int listening = Native.listen(fd, config.backlog());
      if (listening < 0) {
        throw new GleipnirChannelException("cannot listen: " + Native.describe(listening));
      }
      final MemorySegment size = temporary.allocate(4);
      size.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      Native.getsockname(fd, storage, size);
      boundAddress = Native.decode(storage);
    } catch (final RuntimeException e) {
      Native.close(fd);
      arena.close();
      throw e;
    }
    final CompletableFuture<Void> started = new CompletableFuture<>();
    acceptLoop.execute(
        () -> {
          acceptLoop.track(this);
          armAccept();
          started.complete(null);
        });
    await(started, "registering listener");
  }

  @Override
  public SocketAddress localAddress() {
    return boundAddress;
  }

  @Override
  public int activeConnections() {
    return active.get();
  }

  @Override
  public long rejectedConnections() {
    return rejected.get();
  }

  private void armAccept() {
    if (closing) {
      return;
    }
    acceptInFlight = true;
    peerLength.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
    acceptLoop.accept(fd, peerAddress, peerLength, this::onAccept);
  }

  private void onAccept(final int result) {
    acceptInFlight = false;
    if (closing) {
      if (result >= 0) {
        Native.close(result);
      }
      releaseListener();
      return;
    }
    if (result >= 0) {
      dispatch(result);
      armAccept();
      return;
    }
    if (result == -Native.EINTR || result == -103 /* ECONNABORTED */) {
      armAccept();
      return;
    }
    LOG.log(System.Logger.Level.WARNING, "accept failed: {0}", Native.describe(result));
    // Do not spin on a persistent failure such as running out of descriptors.
    acceptLoop.schedule(this::armAccept, 100, TimeUnit.MILLISECONDS);
  }

  private void dispatch(final int accepted) {
    if (!accepting) {
      Native.close(accepted);
      return;
    }
    if (active.get() >= config.maxConnections()) {
      rejected.incrementAndGet();
      Native.close(accepted);
      return;
    }
    active.incrementAndGet();
    final IoUringEventLoop target = loops.get();
    target.execute(() -> adopt(accepted, target));
  }

  private void adopt(final int accepted, final IoUringEventLoop target) {
    final IoUringChannel channel = new IoUringChannel(accepted, config, target);
    channels.add(channel);
    channel
        .closeFuture()
        .thenRun(
            () -> {
              channels.remove(channel);
              active.decrementAndGet();
            });
    try {
      channel.adopt(initializer);
    } catch (final RuntimeException e) {
      LOG.log(System.Logger.Level.DEBUG, "connection setup failed: {0}", e.toString());
    }
  }

  @Override
  public void shutdown(final Duration drainTimeout) {
    accepting = false;
    acceptLoop.execute(this::closeNow);
    await(listenerClosed, "closing listener");
    channels.forEach(channel -> channel.fireUserEventTriggered(ShutdownEvent.INSTANCE));
    awaitDrained(System.nanoTime() + drainTimeout.toNanos());
    channels.forEach(channel -> channel.executor().execute(channel::closeNow));
    awaitDrained(System.nanoTime() + Duration.ofSeconds(2).toNanos());
  }

  @Override
  public void close() {
    shutdown(Duration.ZERO);
  }

  /** Stops accepting; the descriptor is released when the pending accept has completed. */
  @Override
  public void closeNow() {
    if (closing) {
      return;
    }
    closing = true;
    // A pending accept on a listening socket returns once the socket is shut down.
    Native.shutdownBoth(fd);
    if (!acceptInFlight) {
      releaseListener();
    }
  }

  private void releaseListener() {
    if (listenerClosed.isDone()) {
      return;
    }
    acceptLoop.untrack(this);
    Native.close(fd);
    arena.close();
    listenerClosed.complete(null);
  }

  private void awaitDrained(final long deadlineNanos) {
    while (active.get() > 0 && System.nanoTime() < deadlineNanos) {
      try {
        Thread.sleep(POLL_MILLIS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private static void await(final CompletableFuture<Void> future, final String what) {
    try {
      future.get(10, TimeUnit.SECONDS);
    } catch (final ExecutionException | TimeoutException e) {
      throw new GleipnirChannelException("failed " + what, e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GleipnirChannelException("interrupted while " + what, e);
    }
  }
}
