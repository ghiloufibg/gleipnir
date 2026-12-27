package dev.gleipnir.http2;

import java.util.Arrays;

/**
 * One HTTP/2 frame (RFC 9113 section 4.1) with its payload exactly as it appeared on the wire,
 * padding included.
 */
record Http2Frame(int type, int flags, int streamId, byte[] payload) {

  static final int DATA = 0x0;
  static final int HEADERS = 0x1;
  static final int PRIORITY = 0x2;
  static final int RST_STREAM = 0x3;
  static final int SETTINGS = 0x4;
  static final int PUSH_PROMISE = 0x5;
  static final int PING = 0x6;
  static final int GOAWAY = 0x7;
  static final int WINDOW_UPDATE = 0x8;
  static final int CONTINUATION = 0x9;

  static final int FLAG_END_STREAM = 0x1;
  static final int FLAG_ACK = 0x1;
  static final int FLAG_END_HEADERS = 0x4;
  static final int FLAG_PADDED = 0x8;
  static final int FLAG_PRIORITY = 0x20;

  static final int HEADER_LENGTH = 9;

  boolean has(final int flag) {
    return (flags & flag) != 0;
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof Http2Frame that
        && type == that.type
        && flags == that.flags
        && streamId == that.streamId
        && Arrays.equals(payload, that.payload);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(payload) + 31 * (type + 31 * (flags + 31 * streamId));
  }

  @Override
  public String toString() {
    return "Http2Frame(type="
        + type
        + ", flags=0x"
        + Integer.toHexString(flags)
        + ", stream="
        + streamId
        + ", "
        + payload.length
        + " bytes)";
  }
}
