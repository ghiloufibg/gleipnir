package dev.gleipnir.tls;

import javax.net.ssl.SSLSession;

/** User event fired by {@link SslHandler} when the TLS handshake has completed. */
public record TlsHandshakeEvent(SSLSession session) {}
