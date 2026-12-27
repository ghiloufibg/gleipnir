package dev.gleipnir.examples.echo;

import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

/** Sends every byte it receives straight back. Runs unchanged on any transport. */
public final class EchoServer {

  private EchoServer() {}

  public static Server start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return transport.bind(
        address, config, channel -> channel.pipeline().addLast(new EchoHandler()));
  }

  public static Server start(final Transport transport, final int port) {
    return start(transport, new InetSocketAddress(port), TransportConfig.defaults());
  }

  static final class EchoHandler implements ChannelHandler {
    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      ctx.writeAndFlush(msg);
    }
  }
}
