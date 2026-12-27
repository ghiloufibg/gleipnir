package dev.gleipnir.websocket;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;

/** The key computations of the opening handshake of RFC 6455. */
final class WebSocketHandshake {

  private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
  private static final SecureRandom RANDOM = new SecureRandom();

  private WebSocketHandshake() {}

  static String acceptFor(final String key) {
    try {
      final MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
      return Base64.getEncoder()
          .encodeToString(sha1.digest((key + GUID).getBytes(StandardCharsets.US_ASCII)));
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-1 is required by the JDK", e);
    }
  }

  static String newKey() {
    final byte[] nonce = new byte[16];
    RANDOM.nextBytes(nonce);
    return Base64.getEncoder().encodeToString(nonce);
  }

  /** A valid key is the Base64 encoding of exactly 16 bytes. */
  static boolean isValidKey(final String key) {
    try {
      return key != null && Base64.getDecoder().decode(key).length == 16;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }
}
