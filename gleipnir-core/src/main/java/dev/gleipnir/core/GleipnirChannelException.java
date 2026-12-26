package dev.gleipnir.core;

/** Failure in the channel layer. */
public class GleipnirChannelException extends GleipnirException {

  public GleipnirChannelException(final String message) {
    super(message);
  }

  public GleipnirChannelException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
