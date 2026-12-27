package dev.gleipnir.transport.vthread;

import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class VirtualThreadServer implements Server {

  private static final System.Logger LOG = System.getLogger(VirtualThreadServer.class.getName());
  private static final long POLL_MILLIS = 10;

  private final ServerSocket serverSocket;
  private final TransportConfig config;
  private final ChannelInitializer initializer;
  private final TimerExecutor executor;
  private final Set<VirtualThreadChannel> channels = ConcurrentHashMap.newKeySet();
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicLong rejected = new AtomicLong();
  private volatile boolean accepting = true;

  VirtualThreadServer(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer,
      final TimerExecutor executor) {
    this.config = config;
    this.initializer = initializer;
    this.executor = executor;
    try {
      serverSocket = new ServerSocket();
      serverSocket.setReuseAddress(true);
      serverSocket.bind(address, config.backlog());
    } catch (final IOException e) {
      throw new dev.gleipnir.core.GleipnirChannelException("cannot bind " + address, e);
    }
    Thread.ofVirtual().name("gleipnir-accept-" + localAddress()).start(this::acceptLoop);
  }

  @Override
  public SocketAddress localAddress() {
    return serverSocket.getLocalSocketAddress();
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
  public void shutdown(final Duration drainTimeout) {
    accepting = false;
    try {
      serverSocket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "closing server socket failed: {0}", e.toString());
    }
    channels.forEach(channel -> channel.fireUserEventTriggered(ShutdownEvent.INSTANCE));
    final long deadline = System.nanoTime() + drainTimeout.toNanos();
    awaitDrained(deadline);
    channels.forEach(VirtualThreadChannel::close);
    awaitDrained(System.nanoTime() + Duration.ofSeconds(2).toNanos());
  }

  @Override
  public void close() {
    shutdown(Duration.ZERO);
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

  private void acceptLoop() {
    while (accepting) {
      final Socket socket;
      try {
        socket = serverSocket.accept();
      } catch (final IOException e) {
        if (accepting) {
          LOG.log(System.Logger.Level.WARNING, "accept failed", e);
        }
        return;
      }
      if (active.get() >= config.maxConnections()) {
        rejected.incrementAndGet();
        closeQuietly(socket);
        continue;
      }
      active.incrementAndGet();
      Thread.startVirtualThread(() -> serve(socket));
    }
  }

  private void serve(final Socket plain) {
    try {
      final Socket socket = prepare(plain);
      final VirtualThreadChannel channel = new VirtualThreadChannel(socket, config, executor);
      channels.add(channel);
      try {
        channel.run(initializer, new CompletableFuture<>());
      } finally {
        channels.remove(channel);
      }
    } catch (final RuntimeException e) {
      LOG.log(System.Logger.Level.DEBUG, "connection setup failed: {0}", e.toString());
      closeQuietly(plain);
    } finally {
      active.decrementAndGet();
    }
  }

  private Socket prepare(final Socket plain) {
    try {
      plain.setTcpNoDelay(config.tcpNoDelay());
    } catch (final IOException e) {
      throw new dev.gleipnir.core.GleipnirChannelException("cannot configure socket", e);
    }
    if (config.socketUpgrader() == null) {
      return plain;
    }
    final InetSocketAddress peer = (InetSocketAddress) plain.getRemoteSocketAddress();
    return config.socketUpgrader().upgrade(plain, false, peer.getHostString(), peer.getPort());
  }

  private static void closeQuietly(final Socket socket) {
    try {
      socket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
  }
}
