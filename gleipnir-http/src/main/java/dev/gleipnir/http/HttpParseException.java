package dev.gleipnir.http;

import dev.gleipnir.core.GleipnirCodecException;

/** A malformed or over-limit HTTP message. {@link #status()} is the response code to send. */
public final class HttpParseException extends GleipnirCodecException {

  private final int status;

  public HttpParseException(final int status, final String message) {
    super(message);
    this.status = status;
  }

  public int status() {
    return status;
  }
}
