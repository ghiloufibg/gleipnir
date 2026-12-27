package dev.gleipnir.websocket;

import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ShutdownEvent;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The state machine above the frame codec: reassembles fragmented messages, validates UTF-8 and the
 * order of frames, answers pings, runs the closing handshake and calls the listener.
 */
final class WebSocketConnection implements ChannelHandler {

  private static final int NO_MESSAGE = -1;

  private final WebSocketListener listener;
  private final WebSocketSession session;
  private final int maxMessageBytes;
  private final AtomicBoolean closeReported = new AtomicBoolean();
  private final Utf8Validator textValidator = new Utf8Validator();
  private ByteArrayOutputStream message = new ByteArrayOutputStream();
  private int messageOpcode = NO_MESSAGE;
  private boolean closeReceived;
  private int receivedCloseCode = 1006;
  private String receivedCloseReason = "";

  private final PerMessageDeflate compression;
  private boolean messageCompressed;

  WebSocketConnection(
      final WebSocketListener listener,
      final WebSocketSession session,
      final int maxMessageBytes,
      final PerMessageDeflate compression) {
    this.listener = listener;
    this.session = session;
    this.maxMessageBytes = maxMessageBytes;
    this.compression = compression;
  }

  void opened() {
    callListener(() -> listener.onOpen(session));
  }

  @Override
  public void channelRead(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof WebSocketFrame frame)) {
      ctx.fireChannelRead(msg);
      return;
    }
    if (closeReceived) {
      return;
    }
    switch (frame.opcode()) {
      case WebSocketFrame.TEXT, WebSocketFrame.BINARY -> startMessage(frame);
      case WebSocketFrame.CONTINUATION -> continueMessage(frame);
      case WebSocketFrame.PING -> {
        session.sendPong(frame.payload());
        callListener(() -> listener.onPing(session, frame.payload()));
      }
      case WebSocketFrame.PONG -> callListener(() -> listener.onPong(session, frame.payload()));
      case WebSocketFrame.CLOSE -> handleClose(ctx, frame);
      default -> throw new WebSocketProtocolException(1002, "unknown opcode " + frame.opcode());
    }
  }

  @Override
  public void channelInactive(final ChannelContext ctx) {
    if (compression != null) {
      compression.close();
    }
    reportClose();
    ctx.fireChannelInactive();
  }

  @Override
  public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
    if (cause instanceof WebSocketProtocolException protocol) {
      session.sendClose(protocol.closeCode(), new byte[0]);
      ctx.close();
      return;
    }
    callListener(() -> listener.onError(session, cause));
    session.sendClose(1011, new byte[0]);
    ctx.close();
  }

  @Override
  public void userEventTriggered(final ChannelContext ctx, final Object event) {
    if (event == ShutdownEvent.INSTANCE) {
      session.close(1001, "going away");
    } else {
      ctx.fireUserEventTriggered(event);
    }
  }

  private void startMessage(final WebSocketFrame frame) {
    if (messageOpcode != NO_MESSAGE) {
      throw new WebSocketProtocolException(1002, "new data frame inside a fragmented message");
    }
    messageOpcode = frame.opcode();
    messageCompressed = frame.compressed();
    message = new ByteArrayOutputStream();
    textValidator.reset();
    appendFragment(frame);
  }

  private void continueMessage(final WebSocketFrame frame) {
    if (messageOpcode == NO_MESSAGE) {
      throw new WebSocketProtocolException(1002, "continuation without a message to continue");
    }
    appendFragment(frame);
  }

  private void appendFragment(final WebSocketFrame frame) {
    if ((long) message.size() + frame.payload().length > maxMessageBytes) {
      throw new WebSocketProtocolException(1009, "message too large");
    }
    if (messageOpcode == WebSocketFrame.TEXT
        && !messageCompressed
        && !textValidator.accept(frame.payload(), frame.fin())) {
      throw new WebSocketProtocolException(1007, "invalid UTF-8 in text message");
    }
    message.writeBytes(frame.payload());
    if (!frame.fin()) {
      return;
    }
    final int opcode = messageOpcode;
    final byte[] wire = message.toByteArray();
    final boolean wasCompressed = messageCompressed;
    messageOpcode = NO_MESSAGE;
    messageCompressed = false;
    message = new ByteArrayOutputStream();
    final byte[] bytes = wasCompressed ? compression.decompress(wire) : wire;
    if (wasCompressed
        && opcode == WebSocketFrame.TEXT
        && !new Utf8Validator().accept(bytes, true)) {
      throw new WebSocketProtocolException(1007, "invalid UTF-8 in text message");
    }
    if (opcode == WebSocketFrame.TEXT) {
      final String text = new String(bytes, StandardCharsets.UTF_8);
      callListener(() -> listener.onText(session, text));
    } else {
      callListener(() -> listener.onBinary(session, bytes));
    }
  }

  private void handleClose(final ChannelContext ctx, final WebSocketFrame frame) {
    final byte[] payload = frame.payload();
    int code = 1005;
    String reason = "";
    if (payload.length == 1) {
      throw new WebSocketProtocolException(1002, "close frame with a one-byte payload");
    }
    if (payload.length >= 2) {
      code = ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF);
      if (!validReceivedCloseCode(code)) {
        throw new WebSocketProtocolException(1002, "invalid close code " + code);
      }
      final byte[] reasonBytes = java.util.Arrays.copyOfRange(payload, 2, payload.length);
      final Utf8Validator reasonValidator = new Utf8Validator();
      if (!reasonValidator.accept(reasonBytes, true)) {
        throw new WebSocketProtocolException(1007, "invalid UTF-8 in close reason");
      }
      reason = new String(reasonBytes, StandardCharsets.UTF_8);
    }
    closeReceived = true;
    receivedCloseCode = code;
    receivedCloseReason = reason;
    session.sendClose(code == 1005 ? 1000 : code, new byte[0]);
    ctx.close();
  }

  private static boolean validReceivedCloseCode(final int code) {
    return (code >= 1000 && code <= 1003)
        || (code >= 1007 && code <= 1011)
        || (code >= 3000 && code <= 4999);
  }

  private void reportClose() {
    if (!closeReported.compareAndSet(false, true)) {
      return;
    }
    final int code =
        closeReceived ? receivedCloseCode : session.closeSent() ? session.sentCloseCode() : 1006;
    callListener(() -> listener.onClose(session, code, receivedCloseReason));
  }

  private void callListener(final Runnable callback) {
    try {
      callback.run();
    } catch (final RuntimeException e) {
      listenerFailed(e);
    }
  }

  private void listenerFailed(final RuntimeException failure) {
    try {
      listener.onError(session, failure);
    } finally {
      session.sendClose(1011, new byte[0]);
      session.channel().close();
    }
  }
}
