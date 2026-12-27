package dev.gleipnir.examples.udp;

import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Datagram;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

/** Sends every UDP datagram back to its sender. Run with {@code [port] [vthread|nio]}. */
public final class UdpEchoServer {

  private UdpEchoServer() {}

  public static Channel start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return transport.bindDatagram(
        address,
        config,
        channel ->
            channel
                .pipeline()
                .addLast(
                    new ChannelHandler() {
                      @Override
                      public void channelRead(final ChannelContext ctx, final Object msg) {
                        if (msg instanceof Datagram datagram) {
                          ctx.writeAndFlush(new Datagram(datagram.peer(), datagram.content()));
                        } else {
                          ctx.fireChannelRead(msg);
                        }
                      }
                    }));
  }

  public static void main(final String[] args) throws InterruptedException {
    final int port = args.length > 0 ? Integer.parseInt(args[0]) : 9000;
    final boolean eventLoop = args.length > 1 && args[1].equals("nio");
    final Transport transport = eventLoop ? new NioTransport() : new VirtualThreadTransport();
    final Channel channel =
        start(transport, new InetSocketAddress(port), TransportConfig.defaults());
    System.out.println("udp echo on " + channel.localAddress() + " via " + transport.kind());
    Runtime.getRuntime().addShutdownHook(new Thread(transport::close));
    Thread.currentThread().join();
  }
}
