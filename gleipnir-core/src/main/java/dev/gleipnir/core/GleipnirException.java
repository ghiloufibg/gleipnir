package dev.gleipnir.core;

/** Base type of all Gleipnir failures. Unchecked by design. */
public class GleipnirException extends RuntimeException {

  public GleipnirException(final String message) {
    super(message);
  }

  public GleipnirException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
