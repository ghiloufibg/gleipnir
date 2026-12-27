package dev.gleipnir.transport.vthread;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The default transport: one virtual thread per connection with plain blocking reads and writes.
 * Handlers read like ordinary sequential code and stack traces are the normal ones.
 */
public final class VirtualThreadTransport implements Transport {

  private final TimerExecutor executor = new TimerExecutor();
  private final Set<Server> servers = ConcurrentHashMap.newKeySet();
  private final Set<Channel> clients = ConcurrentHashMap.newKeySet();

  @Override
  public Kind kind() {
    return Kind.VIRTUAL_THREAD;
  }

  @Override
  public Server bind(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final Server server = new VirtualThreadServer(address, config, initializer, executor);
    servers.add(server);
    return server;
  }

  @Override
  public Channel connect(
      final SocketAddress address,
      final TransportConfig config,
      final ChannelInitializer initializer) {
    final Socket plain = new Socket();
    final Socket socket;
    try {
      plain.setTcpNoDelay(config.tcpNoDelay());
      plain.connect(address, (int) config.connectTimeout().toMillis());
      socket = upgrade(plain, config, address);
    } catch (final IOException e) {
      closeQuietly(plain);
      throw new GleipnirChannelException("cannot connect to " + address, e);
    } catch (final RuntimeException e) {
      closeQuietly(plain);
      throw e;
    }
    final VirtualThreadChannel channel = new VirtualThreadChannel(socket, config, executor);
    final CompletableFuture<Void> started = new CompletableFuture<>();
    clients.add(channel);
    channel.closeFuture().thenRun(() -> clients.remove(channel));
    Thread.ofVirtual()
        .name("gleipnir-client-" + address)
        .start(() -> channel.run(initializer, started));
    await(started, config, address);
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
    final VirtualThreadDatagramChannel channel =
        new VirtualThreadDatagramChannel(socket, config, executor);
    final CompletableFuture<Void> started = new CompletableFuture<>();
    clients.add(channel);
    channel.closeFuture().thenRun(() -> clients.remove(channel));
    Thread.ofVirtual().name("gleipnir-udp-" + local).start(() -> channel.run(initializer, started));
    await(started, config, local);
    return channel;
  }

  @Override
  public void close() {
    servers.forEach(Server::close);
    clients.forEach(Channel::close);
    executor.shutdown();
  }

  private static Socket upgrade(
      final Socket plain, final TransportConfig config, final SocketAddress address) {
    if (config.socketUpgrader() == null) {
      return plain;
    }
    final String host =
        address instanceof InetSocketAddress inet ? inet.getHostString() : String.valueOf(address);
    final int port = address instanceof InetSocketAddress inet ? inet.getPort() : 0;
    return config.socketUpgrader().upgrade(plain, true, host, port);
  }

  private void await(
      final CompletableFuture<Void> started,
      final TransportConfig config,
      final SocketAddress address) {
    try {
      started.get(config.connectTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (final TimeoutException e) {
      throw new GleipnirTimeoutException("channel to " + address + " did not become active", e);
    } catch (final ExecutionException e) {
      throw new GleipnirChannelException("channel initialization failed", e.getCause());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GleipnirChannelException("interrupted while connecting", e);
    }
  }

  private static void closeQuietly(final Socket socket) {
    try {
      socket.close();
    } catch (final IOException e) {
      System.getLogger(VirtualThreadTransport.class.getName())
          .log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
  }
}
