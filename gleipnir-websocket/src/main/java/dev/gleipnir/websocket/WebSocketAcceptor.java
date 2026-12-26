package dev.gleipnir.websocket;

import dev.gleipnir.http.HttpRequest;

/** Decides whether to accept a WebSocket upgrade request, for example by path or Origin. */
@FunctionalInterface
public interface WebSocketAcceptor {

  /** Returns the listener for the new connection, or null to reject the request with 403. */
  WebSocketListener accept(HttpRequest request);
}
