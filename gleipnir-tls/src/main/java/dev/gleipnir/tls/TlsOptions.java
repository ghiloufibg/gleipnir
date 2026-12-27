package dev.gleipnir.tls;

import java.time.Duration;
import java.util.List;

/**
 * Settings for {@link Tls}.
 *
 * @param requireClientAuth server side: demand a client certificate
 * @param verifyHostname client side: check the server certificate against the host being contacted
 * @param handshakeTimeout how long the handshake may take before the connection is dropped
 * @param applicationProtocols ALPN protocol names in order of preference, for example {@code h2};
 *     empty to not use ALPN
 */
public record TlsOptions(
    boolean requireClientAuth,
    boolean verifyHostname,
    Duration handshakeTimeout,
    List<String> applicationProtocols) {

  public TlsOptions {
    applicationProtocols = List.copyOf(applicationProtocols);
  }

  public TlsOptions(
      final boolean requireClientAuth,
      final boolean verifyHostname,
      final Duration handshakeTimeout) {
    this(requireClientAuth, verifyHostname, handshakeTimeout, List.of());
  }

  public static TlsOptions defaults() {
    return new TlsOptions(false, true, Duration.ofSeconds(30), List.of());
  }

  public TlsOptions withClientAuth(final boolean required) {
    return new TlsOptions(required, verifyHostname, handshakeTimeout, applicationProtocols);
  }

  public TlsOptions withHostnameVerification(final boolean verify) {
    return new TlsOptions(requireClientAuth, verify, handshakeTimeout, applicationProtocols);
  }

  public TlsOptions withHandshakeTimeout(final Duration timeout) {
    return new TlsOptions(requireClientAuth, verifyHostname, timeout, applicationProtocols);
  }

  public TlsOptions withApplicationProtocols(final String... protocols) {
    return new TlsOptions(requireClientAuth, verifyHostname, handshakeTimeout, List.of(protocols));
  }
}
