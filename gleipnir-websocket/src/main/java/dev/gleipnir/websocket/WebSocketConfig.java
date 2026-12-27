package dev.gleipnir.websocket;

import java.time.Duration;

/**
 * @param maxMessageBytes largest accepted frame and reassembled message, after decompression;
 *     larger ones close the connection with code 1009
 * @param closeTimeout how long to wait for the peer's close frame before dropping the connection
 * @param compression true to offer (client) or accept (server) {@code permessage-deflate}
 */
public record WebSocketConfig(int maxMessageBytes, Duration closeTimeout, boolean compression) {

  public WebSocketConfig(final int maxMessageBytes, final Duration closeTimeout) {
    this(maxMessageBytes, closeTimeout, false);
  }

  public static WebSocketConfig defaults() {
    return new WebSocketConfig(16 * 1024 * 1024, Duration.ofSeconds(5), false);
  }

  public WebSocketConfig withMaxMessageBytes(final int value) {
    return new WebSocketConfig(value, closeTimeout, compression);
  }

  public WebSocketConfig withCloseTimeout(final Duration value) {
    return new WebSocketConfig(maxMessageBytes, value, compression);
  }

  public WebSocketConfig withCompression(final boolean value) {
    return new WebSocketConfig(maxMessageBytes, closeTimeout, value);
  }
}
