package dev.gleipnir.transport.epoll;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An event-loop transport that talks to the Linux kernel directly: {@code epoll}, {@code eventfd}
 * and the socket system calls, bound with the foreign function API. It behaves like the NIO
 * transport and runs the same handlers; it needs Linux and {@code --enable-native-access} for this
 * module.
 */
public final class EpollTransport implements Transport {

  private static final AtomicInteger GROUPS = new AtomicInteger();

  private final List<EpollEventLoop> loops = new ArrayList<>();
  private final AtomicInteger next = new AtomicInteger();
  private final Set<Server> servers = ConcurrentHashMap.newKeySet();
  private final Set<Channel> clients = ConcurrentHashMap.newKeySet();

  /** Creates a transport with one loop per available processor, at least two. */
  public EpollTransport() {
    this(Math.max(2, Runtime.getRuntime().availableProcessors()));
  }

  public EpollTransport(final int loopThreads) {
    if (!isAvailable()) {
      throw new GleipnirChannelException("the epoll transport needs Linux");
    }
    if (loopThreads <= 0) {
      throw new GleipnirChannelException("loopThreads must be positive");
    }
    final int id = GROUPS.incrementAndGet();
    for (int i = 0; i < loopThreads; i++) {
      loops.add(new EpollEventLoop("gleipnir-epoll-" + id + "-" + i));
    }
    loops.forEach(EpollEventLoop::start);
  }

  /** True on Linux, the only operating system with epoll. */
  public static boolean isAvailable() {
    // Checked here and not in Native, whose static initializer binds Linux-only symbols.
    return System.getProperty("os.name", "").toLowerCase().contains("linux");
  }

  private EpollEventLoop nextLoop() {
    return loops.get(Math.floorMod(next.getAndIncrement(), loops.size()));
  }

  @Override
  public Kind kind() {
    return Kind.EVENT_LOOP;
  }

  @Override
  public Server bind(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final Server server = new EpollServer(address, this::nextLoop, config, initializer);
    servers.add(server);
    return server;
  }

  @Override
  public Channel connect(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final int fd = Native.socket(Native.domainOf(address), Native.SOCK_STREAM);
    if (fd < 0) {
      throw new GleipnirChannelException("cannot open socket: " + Native.describe(fd));
    }
    final EpollEventLoop loop = nextLoop();
    final EpollChannel channel = new EpollChannel(fd, config, loop);
    clients.add(channel);
    channel.closeFuture().thenRun(() -> clients.remove(channel));
    loop.execute(() -> channel.connect(address, initializer));
    try {
      channel.connected().get(config.connectTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (final TimeoutException e) {
      final GleipnirTimeoutException timeout =
          new GleipnirTimeoutException("connect to " + address + " timed out", e);
      channel.failAndClose(timeout);
      throw timeout;
    } catch (final ExecutionException e) {
      final Throwable cause = e.getCause();
      throw cause instanceof GleipnirChannelException failure
          ? failure
          : new GleipnirChannelException("cannot connect to " + address, cause);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      channel.failAndClose(e);
      throw new GleipnirChannelException("interrupted while connecting", e);
    }
    return channel;
  }

  @Override
  public Channel bindDatagram(
      final SocketAddress local,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final int fd = Native.socket(Native.domainOf(local), Native.SOCK_DGRAM);
    if (fd < 0) {
      throw new GleipnirChannelException("cannot open UDP socket: " + Native.describe(fd));
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment storage = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final int length = Native.encode(local, storage);
      final int bound = Native.bind(fd, storage, length);
      if (bound < 0) {
        Native.close(fd);
        throw new GleipnirChannelException(
            "cannot bind UDP socket to " + local + ": " + Native.describe(bound));
      }
    }
    final EpollEventLoop loop = nextLoop();
    final EpollDatagramChannel channel = new EpollDatagramChannel(fd, config, loop);
    clients.add(channel);
    channel.closeFuture().thenRun(() -> clients.remove(channel));
    loop.execute(() -> channel.register(initializer));
    try {
      channel.started().get(config.connectTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (final TimeoutException e) {
      channel.close();
      throw new GleipnirTimeoutException("datagram channel did not become active", e);
    } catch (final ExecutionException e) {
      throw new GleipnirChannelException("datagram channel initialization failed", e.getCause());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      channel.close();
      throw new GleipnirChannelException("interrupted while binding", e);
    }
    return channel;
  }

  @Override
  public void close() {
    servers.forEach(Server::close);
    clients.forEach(Channel::close);
    loops.forEach(EpollEventLoop::shutdown);
    for (final EpollEventLoop loop : loops) {
      try {
        loop.awaitTermination(5, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
