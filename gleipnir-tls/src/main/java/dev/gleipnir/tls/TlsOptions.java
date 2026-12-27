package dev.gleipnir.tls;

import java.time.Duration;

/**
 * Settings of {@link Tls}.
 *
 * @param requireClientAuth server side: demand a client certificate
 * @param verifyHostname client side: check the server certificate against the host being contacted
 * @param handshakeTimeout how long a handshake may take before the connection is dropped
 */
public record TlsOptions(
    boolean requireClientAuth, boolean verifyHostname, Duration handshakeTimeout) {

  public static TlsOptions defaults() {
    return new TlsOptions(false, true, Duration.ofSeconds(30));
  }

  public TlsOptions withClientAuth(final boolean required) {
    return new TlsOptions(required, verifyHostname, handshakeTimeout);
  }

  public TlsOptions withHostnameVerification(final boolean verify) {
    return new TlsOptions(requireClientAuth, verify, handshakeTimeout);
  }

  public TlsOptions withHandshakeTimeout(final Duration timeout) {
    return new TlsOptions(requireClientAuth, verifyHostname, timeout);
  }
}
