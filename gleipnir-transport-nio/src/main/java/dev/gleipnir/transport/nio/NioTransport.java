package dev.gleipnir.transport.nio;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SocketChannel;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The event-loop transport: a few threads, each running an NIO selector, serve thousands of
 * connections. Handlers run on the loop thread of their channel and must not block.
 */
public final class NioTransport implements Transport {

  private final EventLoopGroup group;
  private final Set<Server> servers = ConcurrentHashMap.newKeySet();
  private final Set<Channel> clients = ConcurrentHashMap.newKeySet();

  /** Creates a transport with one loop per available processor, at least two. */
  public NioTransport() {
    this(Math.max(2, Runtime.getRuntime().availableProcessors()));
  }

  public NioTransport(final int loopThreads) {
    if (loopThreads <= 0) {
      throw new GleipnirChannelException("loopThreads must be positive");
    }
    group = new EventLoopGroup(loopThreads);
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
    final Server server = new NioServer(address, group, config, initializer);
    servers.add(server);
    return server;
  }

  @Override
  public Channel connect(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final SocketChannel socket;
    try {
      socket = SocketChannel.open();
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot open socket", e);
    }
    final EventLoop loop = group.next();
    final NioChannel channel = new NioChannel(socket, config, loop);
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
    final DatagramChannel socket;
    try {
      socket = DatagramChannel.open();
      socket.bind(local);
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot bind UDP socket to " + local, e);
    }
    final EventLoop loop = group.next();
    final NioDatagramChannel channel = new NioDatagramChannel(socket, config, loop);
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
    group.shutdown();
  }
}
