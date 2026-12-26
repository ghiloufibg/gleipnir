package dev.gleipnir.websocket;

import java.time.Duration;

/**
 * @param maxMessageBytes largest accepted frame and reassembled message; larger ones close the
 *     connection with code 1009
 * @param closeTimeout how long to wait for the peer's close frame before dropping the connection
 */
public record WebSocketConfig(int maxMessageBytes, Duration closeTimeout) {

  public static WebSocketConfig defaults() {
    return new WebSocketConfig(16 * 1024 * 1024, Duration.ofSeconds(5));
  }

  public WebSocketConfig withMaxMessageBytes(final int value) {
    return new WebSocketConfig(value, closeTimeout);
  }

  public WebSocketConfig withCloseTimeout(final Duration value) {
    return new WebSocketConfig(maxMessageBytes, value);
  }
}
