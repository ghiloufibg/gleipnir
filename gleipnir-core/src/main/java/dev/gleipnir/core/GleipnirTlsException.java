package dev.gleipnir.core;

/** Failure in the tls layer. */
public class GleipnirTlsException extends GleipnirException {

  public GleipnirTlsException(final String message) {
    super(message);
  }

  public GleipnirTlsException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
