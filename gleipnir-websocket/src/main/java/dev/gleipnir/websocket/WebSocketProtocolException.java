package dev.gleipnir.websocket;

import dev.gleipnir.core.GleipnirCodecException;

/** A frame or message that violates RFC 6455; {@link #closeCode()} is what to send to the peer. */
public final class WebSocketProtocolException extends GleipnirCodecException {

  private final int closeCode;

  public WebSocketProtocolException(final int closeCode, final String message) {
    super(message);
    this.closeCode = closeCode;
  }

  public int closeCode() {
    return closeCode;
  }
}
