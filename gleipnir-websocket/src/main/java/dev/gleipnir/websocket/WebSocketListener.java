package dev.gleipnir.websocket;

/**
 * Receives the events of one WebSocket connection. All methods have empty defaults. On the
 * event-loop transport they run on the loop thread and must not block.
 */
public interface WebSocketListener {

  /** The handshake is complete and messages can be sent. */
  default void onOpen(final WebSocketSession session) {}

  default void onText(final WebSocketSession session, final String text) {}

  default void onBinary(final WebSocketSession session, final byte[] data) {}

  /** A ping arrived; the matching pong has already been sent. */
  default void onPing(final WebSocketSession session, final byte[] payload) {}

  default void onPong(final WebSocketSession session, final byte[] payload) {}

  /**
   * The connection ended. {@code code} is the close code of the closing handshake, or 1006 if the
   * connection dropped without one.
   */
  default void onClose(final WebSocketSession session, final int code, final String reason) {}

  /** A listener callback threw, or the connection failed. The connection is closed afterwards. */
  default void onError(final WebSocketSession session, final Throwable cause) {}
}
