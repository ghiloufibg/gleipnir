package dev.gleipnir.websocket;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.http.HttpRequest;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** The sending side of one WebSocket connection. Safe to use from any thread. */
public final class WebSocketSession {

  private static final int MAX_CONTROL_PAYLOAD = 125;

  private final Channel channel;
  private final HttpRequest handshakeRequest;
  private final Duration closeTimeout;
  private final AtomicBoolean closeSent = new AtomicBoolean();
  private volatile int sentCloseCode = 1006;

  private final PerMessageDeflate compression;
  private final Object sendLock = new Object();

  WebSocketSession(
      final Channel channel,
      final HttpRequest handshakeRequest,
      final Duration closeTimeout,
      final PerMessageDeflate compression) {
    this.channel = channel;
    this.handshakeRequest = handshakeRequest;
    this.closeTimeout = closeTimeout;
    this.compression = compression;
  }

  /** True if messages are compressed with {@code permessage-deflate} on this connection. */
  public boolean isCompressed() {
    return compression != null;
  }

  /** The upgrade request on the server side; null on the client side. */
  public HttpRequest handshakeRequest() {
    return handshakeRequest;
  }

  public Channel channel() {
    return channel;
  }

  public SocketAddress remoteAddress() {
    return channel.remoteAddress();
  }

  /** True until a close frame has been sent or the connection dropped. */
  public boolean isOpen() {
    return channel.isActive() && !closeSent.get();
  }

  public void sendText(final String text) {
    sendData(WebSocketFrame.TEXT, text.getBytes(StandardCharsets.UTF_8));
  }

  public void sendBinary(final byte[] data) {
    sendData(WebSocketFrame.BINARY, data);
  }

  public void sendPing(final byte[] payload) {
    if (payload.length > MAX_CONTROL_PAYLOAD) {
      throw new IllegalArgumentException("control frame payload is limited to 125 bytes");
    }
    sendData(WebSocketFrame.PING, payload);
  }

  /** Starts a normal closing handshake (code 1000). */
  public void close() {
    close(1000, "");
  }

  /**
   * Starts the closing handshake. The connection is dropped when the peer answers or after the
   * close timeout.
   *
   * @param code 1000-1003, 1007-1011 or 3000-4999
   * @param reason at most 123 bytes of UTF-8
   */
  public void close(final int code, final String reason) {
    final boolean usable =
        (code >= 1000 && code <= 1003)
            || (code >= 1007 && code <= 1011)
            || (code >= 3000 && code <= 4999);
    if (!usable) {
      throw new IllegalArgumentException("close code " + code + " cannot be sent");
    }
    final byte[] reasonBytes = reason.getBytes(StandardCharsets.UTF_8);
    if (reasonBytes.length > MAX_CONTROL_PAYLOAD - 2) {
      throw new IllegalArgumentException("close reason is limited to 123 bytes");
    }
    sendClose(code, reasonBytes);
  }

  /** Sends the close frame once; later calls do nothing. */
  void sendClose(final int code, final byte[] reasonBytes) {
    if (!closeSent.compareAndSet(false, true)) {
      return;
    }
    sentCloseCode = code;
    final byte[] payload = new byte[2 + reasonBytes.length];
    payload[0] = (byte) (code >> 8);
    payload[1] = (byte) code;
    System.arraycopy(reasonBytes, 0, payload, 2, reasonBytes.length);
    if (channel.isActive()) {
      try {
        channel.writeAndFlush(new WebSocketFrame(true, WebSocketFrame.CLOSE, payload));
      } catch (final GleipnirChannelException alreadyClosed) {
        return;
      }
      channel.executor().schedule(channel::close, closeTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
  }

  void sendPong(final byte[] payload) {
    if (channel.isActive() && !closeSent.get()) {
      channel.writeAndFlush(new WebSocketFrame(true, WebSocketFrame.PONG, payload));
    }
  }

  boolean closeSent() {
    return closeSent.get();
  }

  int sentCloseCode() {
    return sentCloseCode;
  }

  private void sendData(final int opcode, final byte[] payload) {
    if (closeSent.get() || !channel.isActive()) {
      throw new GleipnirChannelException("WebSocket is closed");
    }
    final boolean data = opcode == WebSocketFrame.TEXT || opcode == WebSocketFrame.BINARY;
    if (compression == null || !data || payload.length == 0) {
      channel.writeAndFlush(new WebSocketFrame(true, opcode, payload));
      return;
    }
    // The compression window carries from one message to the next, so compressing and queueing
    // must happen in the same order for every sender.
    synchronized (sendLock) {
      channel.writeAndFlush(new WebSocketFrame(true, opcode, compression.compress(payload), true));
    }
  }
}
