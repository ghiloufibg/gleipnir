package dev.gleipnir.core;

/** Failure in the codec layer. */
public class GleipnirCodecException extends GleipnirException {

  public GleipnirCodecException(final String message) {
    super(message);
  }

  public GleipnirCodecException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
