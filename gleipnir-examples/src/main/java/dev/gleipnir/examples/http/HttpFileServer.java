package dev.gleipnir.examples.http;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpServer;
import dev.gleipnir.http.StaticFileHandler;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Serves a directory over HTTP/1.1. Run with {@code <directory> [port] [vthread|nio]}; the same
 * handler runs on either transport.
 */
public final class HttpFileServer {

  private HttpFileServer() {}

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final Path root) {
    return HttpServer.start(transport, address, config, new StaticFileHandler(root));
  }

  public static void main(final String[] args) throws InterruptedException {
    final Path root = Path.of(args.length > 0 ? args[0] : ".");
    final int port = args.length > 1 ? Integer.parseInt(args[1]) : 8080;
    final boolean eventLoop = args.length > 2 && args[2].equals("nio");
    final Transport transport = eventLoop ? new NioTransport() : new VirtualThreadTransport();
    final Server server =
        start(transport, new InetSocketAddress(port), TransportConfig.defaults(), root);
    System.out.println(
        "serving "
            + root.toAbsolutePath()
            + " on "
            + server.localAddress()
            + " via "
            + transport.kind());
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  server.shutdown(Duration.ofSeconds(5));
                  transport.close();
                }));
    Thread.currentThread().join();
  }
}
