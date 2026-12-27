package dev.gleipnir.examples.websocket;

import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import dev.gleipnir.websocket.WebSocketConfig;
import dev.gleipnir.websocket.WebSocketListener;
import dev.gleipnir.websocket.WebSocketServer;
import dev.gleipnir.websocket.WebSocketSession;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;

/**
 * Echoes every WebSocket text and binary message back. Run with {@code [port] [vthread|nio]
 * [deflate]}; the last argument enables {@code permessage-deflate}.
 */
public final class WebSocketEchoServer {

  private WebSocketEchoServer() {}

  public static Server start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    return start(transport, address, config, WebSocketConfig.defaults());
  }

  public static Server start(
      final Transport transport,
      final SocketAddress address,
      final TransportConfig config,
      final WebSocketConfig webSocketConfig) {
    return WebSocketServer.start(
        transport,
        address,
        config,
        webSocketConfig,
        request ->
            new WebSocketListener() {
              @Override
              public void onText(final WebSocketSession session, final String text) {
                session.sendText(text);
              }

              @Override
              public void onBinary(final WebSocketSession session, final byte[] data) {
                session.sendBinary(data);
              }
            });
  }

  public static void main(final String[] args) throws InterruptedException {
    final int port = args.length > 0 ? Integer.parseInt(args[0]) : 9001;
    final boolean eventLoop = args.length > 1 && args[1].equals("nio");
    final boolean deflate = args.length > 2 && args[2].equals("deflate");
    final Transport transport = eventLoop ? new NioTransport() : new VirtualThreadTransport();
    final Server server =
        start(
            transport,
            new InetSocketAddress(port),
            TransportConfig.defaults(),
            WebSocketConfig.defaults().withCompression(deflate));
    System.out.println(
        "websocket echo on "
            + server.localAddress()
            + " via "
            + transport.kind()
            + (deflate ? " with permessage-deflate" : ""));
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
