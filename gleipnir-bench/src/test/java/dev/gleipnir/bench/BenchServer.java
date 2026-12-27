package dev.gleipnir.bench;

import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpHeaders;
import dev.gleipnir.http.HttpResponse;
import dev.gleipnir.http.HttpServer;
import dev.gleipnir.transport.linux.EpollTransport;
import dev.gleipnir.transport.linux.IoUringTransport;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import java.net.InetSocketAddress;
import java.util.Arrays;

/**
 * An HTTP server answering every request with the same 1 KB body, for load tests with {@code wrk}.
 * Run with {@code <vthread|nio|epoll|iouring|netty> <port> [loopThreads]}; {@code nio} and {@code
 * netty} use the same number of event-loop threads so they can be compared.
 */
public final class BenchServer {

  private static final byte[] BODY = new byte[1024];

  static {
    Arrays.fill(BODY, (byte) 'x');
  }

  private BenchServer() {}

  public static void main(final String[] args) throws Exception {
    final String kind = args[0];
    final int port = Integer.parseInt(args[1]);
    final int threads =
        args.length > 2 ? Integer.parseInt(args[2]) : Runtime.getRuntime().availableProcessors();
    switch (kind) {
      case "vthread" -> startGleipnir(new VirtualThreadTransport(), port);
      case "nio" -> startGleipnir(new NioTransport(threads), port);
      case "epoll" -> startGleipnir(new EpollTransport(threads), port);
      case "iouring" -> startGleipnir(new IoUringTransport(threads), port);
      case "netty" -> startNetty(port, threads);
      default -> throw new IllegalArgumentException("unknown server " + kind);
    }
    System.out.println(kind + " listening on " + port);
    Thread.currentThread().join();
  }

  private static void startGleipnir(final Transport transport, final int port) {
    final HttpResponse response =
        new HttpResponse(200, HttpHeaders.of("Content-Type", "text/plain"), BODY);
    HttpServer.start(
        transport, new InetSocketAddress(port), TransportConfig.defaults(), request -> response);
  }

  private static void startNetty(final int port, final int threads) throws InterruptedException {
    final NioEventLoopGroup boss = new NioEventLoopGroup(1);
    final NioEventLoopGroup workers = new NioEventLoopGroup(threads);
    new ServerBootstrap()
        .group(boss, workers)
        .channel(NioServerSocketChannel.class)
        .option(ChannelOption.SO_BACKLOG, 1024)
        .childHandler(
            new ChannelInitializer<SocketChannel>() {
              @Override
              protected void initChannel(final SocketChannel channel) {
                channel
                    .pipeline()
                    .addLast(new HttpServerCodec())
                    .addLast(new HttpObjectAggregator(65536))
                    .addLast(new Respond());
              }
            })
        .bind(port)
        .sync();
  }

  private static final class Respond extends SimpleChannelInboundHandler<FullHttpRequest> {
    @Override
    protected void channelRead0(final ChannelHandlerContext ctx, final FullHttpRequest request) {
      final FullHttpResponse response =
          new DefaultFullHttpResponse(
              HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(BODY));
      response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain");
      response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, BODY.length);
      final boolean keepAlive = HttpUtil.isKeepAlive(request);
      if (keepAlive) {
        response.headers().set(HttpHeaderNames.CONNECTION, "keep-alive");
      }
      final var written = ctx.writeAndFlush(response);
      if (!keepAlive) {
        written.addListener(ChannelFutureListener.CLOSE);
      }
    }
  }
}
