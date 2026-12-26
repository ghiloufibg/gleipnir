package dev.gleipnir.transport.nio;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Accepts on one loop and hands each connection to the next loop of the group. */
final class NioServer implements Server, EventLoop.KeyHandler {

  private static final System.Logger LOG = System.getLogger(NioServer.class.getName());
  private static final long POLL_MILLIS = 10;

  private final ServerSocketChannel serverSocket;
  private final EventLoopGroup group;
  private final EventLoop acceptLoop;
  private final TransportConfig config;
  private final ChannelInitializer initializer;
  private final Set<NioChannel> channels = ConcurrentHashMap.newKeySet();
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicLong rejected = new AtomicLong();
  private volatile boolean accepting = true;
  private SelectionKey key;

  NioServer(
      final SocketAddress address,
      final EventLoopGroup group,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    this.group = group;
    this.config = config;
    this.initializer = initializer;
    this.acceptLoop = group.next();
    try {
      serverSocket = ServerSocketChannel.open();
      serverSocket.configureBlocking(false);
      serverSocket.bind(address, config.backlog());
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot bind " + address, e);
    }
    final CompletableFuture<Void> registered = new CompletableFuture<>();
    acceptLoop.execute(
        () -> {
          try {
            key = serverSocket.register(acceptLoop.selector(), SelectionKey.OP_ACCEPT, this);
            registered.complete(null);
          } catch (final IOException e) {
            registered.completeExceptionally(e);
          }
        });
    await(registered, "registering listener");
  }

  @Override
  public SocketAddress localAddress() {
    try {
      return serverSocket.getLocalAddress();
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot read local address", e);
    }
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
  public void handle(final SelectionKey selected) {
    try {
      SocketChannel accepted;
      while ((accepted = serverSocket.accept()) != null) {
        dispatch(accepted);
      }
    } catch (final IOException e) {
      if (accepting) {
        LOG.log(System.Logger.Level.WARNING, "accept failed", e);
      }
    }
  }

  private void dispatch(final SocketChannel accepted) {
    if (!accepting) {
      closeQuietly(accepted);
      return;
    }
    if (active.get() >= config.maxConnections()) {
      rejected.incrementAndGet();
      closeQuietly(accepted);
      return;
    }
    active.incrementAndGet();
    final EventLoop target = group.next();
    target.execute(() -> adopt(accepted, target));
  }

  private void adopt(final SocketChannel accepted, final EventLoop target) {
    final NioChannel channel = new NioChannel(accepted, config, target);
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
    try {
      if (key != null) {
        key.cancel();
      }
      serverSocket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "closing listener failed: {0}", e.toString());
    }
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

  private static void closeQuietly(final SocketChannel socket) {
    try {
      socket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
  }
}
