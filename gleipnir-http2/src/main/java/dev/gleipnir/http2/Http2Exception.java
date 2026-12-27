package dev.gleipnir.http2;

import dev.gleipnir.core.GleipnirCodecException;

/**
 * A violation of RFC 9113. A stream error resets one stream; a connection error ends the connection
 * with GOAWAY.
 */
public final class Http2Exception extends GleipnirCodecException {

  /** Error codes of RFC 9113 section 7. */
  public static final int NO_ERROR = 0x0;

  public static final int PROTOCOL_ERROR = 0x1;
  public static final int INTERNAL_ERROR = 0x2;
  public static final int FLOW_CONTROL_ERROR = 0x3;
  public static final int SETTINGS_TIMEOUT = 0x4;
  public static final int STREAM_CLOSED = 0x5;
  public static final int FRAME_SIZE_ERROR = 0x6;
  public static final int REFUSED_STREAM = 0x7;
  public static final int CANCEL = 0x8;
  public static final int COMPRESSION_ERROR = 0x9;
  public static final int CONNECT_ERROR = 0xA;
  public static final int ENHANCE_YOUR_CALM = 0xB;
  public static final int INADEQUATE_SECURITY = 0xC;
  public static final int HTTP_1_1_REQUIRED = 0xD;

  private final int errorCode;
  private final int streamId;

  private Http2Exception(final int errorCode, final int streamId, final String message) {
    super(message);
    this.errorCode = errorCode;
    this.streamId = streamId;
  }

  static Http2Exception connectionError(final int errorCode, final String message) {
    return new Http2Exception(errorCode, 0, message);
  }

  static Http2Exception streamError(final int streamId, final int errorCode, final String message) {
    return new Http2Exception(errorCode, streamId, message);
  }

  public int errorCode() {
    return errorCode;
  }

  /** The affected stream, or 0 for an error that ends the whole connection. */
  public int streamId() {
    return streamId;
  }

  public boolean isStreamError() {
    return streamId != 0;
  }
}
