package dev.gleipnir.http2;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpResponse;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;

/**
 * Serves HTTP/2 (cleartext, prior knowledge) and HTTP/1.1 on one port. {@code GET} answers with a
 * greeting and {@code POST} echoes the body. Run with {@code [port] [vthread|nio] [h2only]}.
 */
public final class Http2TestServer {

  private Http2TestServer() {}

  public static HttpHandler handler() {
    return request -> {
      if (request.path().equals("/slow")) {
        try {
          Thread.sleep(2000);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return request.method().equals("POST")
          ? HttpResponse.ok(request.body(), "application/octet-stream")
          : HttpResponse.text(200, "hello from " + request.version() + " " + request.path());
    };
  }

  public static Server start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return Http2Server.start(transport, address, config, handler());
  }

  /** Accepts only HTTP/2; an HTTP/1.1 client is sent GOAWAY. */
  public static Server startHttp2Only(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return transport.bind(
        address, config, Http2Server.http2OnlyInitializer(HttpLimits.defaults(), handler()));
  }

  public static void main(final String[] args) throws InterruptedException {
    final int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;
    final boolean eventLoop = args.length > 1 && args[1].equals("nio");
    final Transport transport = eventLoop ? new NioTransport() : new VirtualThreadTransport();
    final boolean http2Only = args.length > 2 && args[2].equals("h2only");
    final InetSocketAddress address = new InetSocketAddress(port);
    final Server server =
        http2Only
            ? startHttp2Only(transport, address, TransportConfig.defaults())
            : start(transport, address, TransportConfig.defaults());
    System.out.println("http/2 demo on " + server.localAddress() + " via " + transport.kind());
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  server.shutdown(Duration.ofSeconds(2));
                  transport.close();
                }));
    Thread.currentThread().join();
  }
}
