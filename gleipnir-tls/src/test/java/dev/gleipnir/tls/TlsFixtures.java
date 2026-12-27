package dev.gleipnir.tls;

import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.transport.linux.EpollTransport;
import dev.gleipnir.transport.linux.IoUringTransport;
import dev.gleipnir.transport.nio.NioTransport;
import dev.gleipnir.transport.vthread.VirtualThreadTransport;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.provider.Arguments;

final class TlsFixtures {

  static final InetSocketAddress ANY_PORT =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
  private static final char[] PASSWORD = "changeit".toCharArray();

  private TlsFixtures() {}

  /** Every transport crossed with the TLS versions worth testing. */
  static Stream<Arguments> transportsAndProtocols() {
    return Stream.of("TLSv1.3", "TLSv1.2")
        .flatMap(
            protocol ->
                transports()
                    .map(
                        transport ->
                            Arguments.of(transport.get()[0], Named.of(protocol, protocol))));
  }

  static Stream<Arguments> transports() {
    final Stream.Builder<Arguments> all = Stream.builder();
    all.add(
        Arguments.of(
            Named.of("virtual-thread", (Supplier<Transport>) VirtualThreadTransport::new)));
    all.add(Arguments.of(Named.of("event-loop", (Supplier<Transport>) () -> new NioTransport(2))));
    if (EpollTransport.isAvailable()) {
      all.add(Arguments.of(Named.of("epoll", (Supplier<Transport>) () -> new EpollTransport(2))));
    }
    if (IoUringTransport.isAvailable()) {
      all.add(
          Arguments.of(Named.of("io-uring", (Supplier<Transport>) () -> new IoUringTransport(2))));
    }
    return all.build();
  }

  static SSLContext serverContext(final String protocol) {
    return context(protocol, keyManagers(), trustManagers());
  }

  /** A client that trusts the test certificate and presents it as its own client certificate. */
  static SSLContext clientContext(final String protocol) {
    return context(protocol, keyManagers(), trustManagers());
  }

  static SSLContext clientContextWithoutCertificate(final String protocol) {
    return context(protocol, null, trustManagers());
  }

  /** A client that trusts nothing. */
  static SSLContext untrustingClientContext(final String protocol) {
    try {
      final KeyStore empty = KeyStore.getInstance("PKCS12");
      empty.load(null, null);
      final TrustManagerFactory factory =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      factory.init(empty);
      return context(protocol, null, factory.getTrustManagers());
    } catch (final GeneralSecurityException | IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static SSLContext context(
      final String protocol,
      final javax.net.ssl.KeyManager[] keyManagers,
      final javax.net.ssl.TrustManager[] trustManagers) {
    try {
      final SSLContext context = SSLContext.getInstance(protocol);
      context.init(keyManagers, trustManagers, null);
      return context;
    } catch (final GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static KeyStore keystore() {
    try (InputStream in = TlsFixtures.class.getResourceAsStream("/test-keystore.p12")) {
      final KeyStore keystore = KeyStore.getInstance("PKCS12");
      keystore.load(in, PASSWORD);
      return keystore;
    } catch (final GeneralSecurityException | IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static javax.net.ssl.KeyManager[] keyManagers() {
    try {
      final KeyManagerFactory factory =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      factory.init(keystore(), PASSWORD);
      return factory.getKeyManagers();
    } catch (final GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static javax.net.ssl.TrustManager[] trustManagers() {
    try {
      final TrustManagerFactory factory =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      factory.init(keystore());
      return factory.getTrustManagers();
    } catch (final GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  static void await(final Duration timeout, final BooleanSupplier condition) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("condition not met within " + timeout);
      }
      try {
        Thread.sleep(10);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted", e);
      }
    }
  }
}
