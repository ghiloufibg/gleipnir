package dev.gleipnir.transport.epoll;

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
final class EpollServer implements Server, EpollEventLoop.FdHandler {

  private static final System.Logger LOG = System.getLogger(EpollServer.class.getName());
  private static final long POLL_MILLIS = 10;

  private final int fd;
  private final SocketAddress boundAddress;
  private final Supplier<EpollEventLoop> loops;
  private final EpollEventLoop acceptLoop;
  private final TransportConfig config;
  private final ChannelInitializer initializer;
  private final Set<EpollChannel> channels = ConcurrentHashMap.newKeySet();
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicLong rejected = new AtomicLong();
  private volatile boolean accepting = true;
  private boolean closed;

  EpollServer(
      final SocketAddress address,
      final Supplier<EpollEventLoop> loops,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    this.loops = loops;
    this.config = config;
    this.initializer = initializer;
    this.acceptLoop = loops.get();
    fd = Native.socket(Native.domainOf(address), Native.SOCK_STREAM);
    if (fd < 0) {
      throw new GleipnirChannelException("cannot create socket: " + Native.describe(fd));
    }
    try (Arena arena = Arena.ofConfined()) {
      Native.setIntOption(fd, Native.SOL_SOCKET, Native.SO_REUSEADDR, 1);
      final MemorySegment storage = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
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
      final MemorySegment size = arena.allocate(4);
      size.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      Native.getsockname(fd, storage, size);
      boundAddress = Native.decode(storage);
    } catch (final RuntimeException e) {
      Native.close(fd);
      throw e;
    }
    final CompletableFuture<Void> registered = new CompletableFuture<>();
    acceptLoop.execute(
        () -> {
          try {
            acceptLoop.attach(fd, this);
            acceptLoop.register(fd, Native.EPOLLIN);
            registered.complete(null);
          } catch (final RuntimeException e) {
            registered.completeExceptionally(e);
          }
        });
    await(registered, "registering listener");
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

  @Override
  public void handle(final int events) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment address = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final MemorySegment length = arena.allocate(4);
      while (true) {
        length.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
        final int accepted = Native.accept(fd, address, length);
        if (accepted == -Native.EAGAIN) {
          return;
        }
        if (accepted == -Native.EINTR) {
          continue;
        }
        if (accepted < 0) {
          if (accepting) {
            LOG.log(System.Logger.Level.WARNING, "accept failed: {0}", Native.describe(accepted));
          }
          return;
        }
        dispatch(accepted);
      }
    }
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
    final EpollEventLoop target = loops.get();
    target.execute(() -> adopt(accepted, target));
  }

  private void adopt(final int accepted, final EpollEventLoop target) {
    final EpollChannel channel = new EpollChannel(accepted, config, target);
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
    final CompletableFuture<Void> unbound = new CompletableFuture<>();
    acceptLoop.execute(
        () -> {
          closeNow();
          unbound.complete(null);
        });
    await(unbound, "closing listener");
    channels.forEach(channel -> channel.fireUserEventTriggered(ShutdownEvent.INSTANCE));
    awaitDrained(System.nanoTime() + drainTimeout.toNanos());
    channels.forEach(channel -> channel.executor().execute(channel::closeNow));
    awaitDrained(System.nanoTime() + Duration.ofSeconds(2).toNanos());
  }

  @Override
  public void close() {
    shutdown(Duration.ZERO);
  }

  @Override
  public void closeNow() {
    if (closed) {
      return;
    }
    closed = true;
    acceptLoop.deregister(fd);
    Native.close(fd);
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
