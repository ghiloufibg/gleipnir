package dev.gleipnir.core;

/** Failure in the timeout layer. */
public class GleipnirTimeoutException extends GleipnirException {

  public GleipnirTimeoutException(final String message) {
    super(message);
  }

  public GleipnirTimeoutException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
