package dev.gleipnir.transport.linux;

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
 * An event-loop transport on Linux {@code io_uring}: instead of being told that a socket is ready,
 * each loop submits accepts, receives and sends to the kernel and handles their completions. It
 * runs the same handlers as the other transports.
 *
 * <p>It needs Linux 5.11 or newer, {@code --enable-native-access}, and an environment that allows
 * the {@code io_uring} system calls; container runtimes often block them by default, which {@link
 * #isAvailable()} reports as unavailable.
 */
public final class IoUringTransport implements Transport {

  private static final AtomicInteger GROUPS = new AtomicInteger();
  private static volatile Boolean available;

  private final List<IoUringEventLoop> loops = new ArrayList<>();
  private final AtomicInteger next = new AtomicInteger();
  private final Set<Server> servers = ConcurrentHashMap.newKeySet();
  private final Set<Channel> clients = ConcurrentHashMap.newKeySet();

  /** Creates a transport with one loop per available processor, at least two. */
  public IoUringTransport() {
    this(Math.max(2, Runtime.getRuntime().availableProcessors()));
  }

  public IoUringTransport(final int loopThreads) {
    if (!isAvailable()) {
      throw new GleipnirChannelException("io_uring is not available here");
    }
    if (loopThreads <= 0) {
      throw new GleipnirChannelException("loopThreads must be positive");
    }
    final int id = GROUPS.incrementAndGet();
    for (int i = 0; i < loopThreads; i++) {
      loops.add(new IoUringEventLoop("gleipnir-io-uring-" + id + "-" + i));
    }
    loops.forEach(IoUringEventLoop::start);
  }

  /** True on Linux when the kernel lets this process create an {@code io_uring}. */
  public static boolean isAvailable() {
    Boolean known = available;
    if (known == null) {
      known = EpollTransport.isAvailable() && probe();
      available = known;
    }
    return known;
  }

  private static boolean probe() {
    try {
      final IoUring ring = new IoUring(4);
      ring.close();
      return true;
    } catch (final RuntimeException | LinkageError e) {
      return false;
    }
  }

  private IoUringEventLoop nextLoop() {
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
    final Server server = new IoUringServer(address, this::nextLoop, config, initializer);
    servers.add(server);
    return server;
  }

  @Override
  public Channel connect(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final int fd = Native.socketBlocking(Native.domainOf(address), Native.SOCK_STREAM);
    if (fd < 0) {
      throw new GleipnirChannelException("cannot open socket: " + Native.describe(fd));
    }
    final IoUringEventLoop loop = nextLoop();
    final IoUringChannel channel = new IoUringChannel(fd, config, loop);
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
    final int fd = Native.socketBlocking(Native.domainOf(local), Native.SOCK_DGRAM);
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
    final IoUringEventLoop loop = nextLoop();
    final IoUringDatagramChannel channel = new IoUringDatagramChannel(fd, config, loop);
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
    loops.forEach(IoUringEventLoop::shutdown);
    for (final IoUringEventLoop loop : loops) {
      try {
        loop.awaitTermination(10, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
