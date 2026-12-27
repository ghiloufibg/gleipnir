package dev.gleipnir.websocket;

import java.util.Arrays;

/**
 * One WebSocket frame as defined by RFC 6455, with its payload already unmasked.
 *
 * @param fin true on the last frame of a message
 * @param opcode 0 continuation, 1 text, 2 binary, 8 close, 9 ping, 10 pong
 * @param compressed true if the RSV1 bit is set, which with {@code permessage-deflate} marks the
 *     first frame of a compressed message (RFC 7692)
 */
public record WebSocketFrame(boolean fin, int opcode, byte[] payload, boolean compressed) {

  public static final int CONTINUATION = 0x0;
  public static final int TEXT = 0x1;
  public static final int BINARY = 0x2;
  public static final int CLOSE = 0x8;
  public static final int PING = 0x9;
  public static final int PONG = 0xA;

  public WebSocketFrame(final boolean fin, final int opcode, final byte[] payload) {
    this(fin, opcode, payload, false);
  }

  public boolean isControl() {
    return opcode >= 0x8;
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof WebSocketFrame that
        && fin == that.fin
        && opcode == that.opcode
        && compressed == that.compressed
        && Arrays.equals(payload, that.payload);
  }

  @Override
  public int hashCode() {
    return 31 * (31 * (31 * Boolean.hashCode(fin) + opcode) + Boolean.hashCode(compressed))
        + Arrays.hashCode(payload);
  }

  @Override
  public String toString() {
    return "WebSocketFrame(fin="
        + fin
        + ", opcode="
        + opcode
        + (compressed ? ", compressed" : "")
        + ", "
        + payload.length
        + " bytes)";
  }
}
