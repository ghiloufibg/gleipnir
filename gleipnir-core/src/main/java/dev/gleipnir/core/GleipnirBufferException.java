package dev.gleipnir.core;

/** Failure in the buffer layer. */
public class GleipnirBufferException extends GleipnirException {

  public GleipnirBufferException(final String message) {
    super(message);
  }

  public GleipnirBufferException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
