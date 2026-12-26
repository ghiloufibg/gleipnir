package dev.gleipnir.tls;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.GleipnirTlsException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSession;

/**
 * TLS for the event-loop transport, driving an {@link SSLEngine} inside the pipeline. Place it
 * first. Inbound ciphertext is turned into plaintext {@link Buffer}s for the handlers after it;
 * their outbound plaintext is encrypted on the way to the transport.
 *
 * <p>The engine never blocks, so the handler is a small state machine: after every read, flush or
 * delegated task it repeats the step the engine asks for ({@code NEED_TASK}, {@code NEED_WRAP},
 * {@code NEED_UNWRAP}) until nothing more can be done without new data. The same loop handles the
 * initial handshake, TLS 1.2 renegotiation and TLS 1.3 key updates.
 *
 * <p>Delegated tasks (certificate validation) run inline on the event loop thread.
 */
public final class SslHandler implements ChannelHandler {

  private static final System.Logger LOG = System.getLogger(SslHandler.class.getName());
  private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

  private final SSLEngine engine;
  private final Duration handshakeTimeout;
  private final CompletableFuture<SSLSession> handshakeFuture = new CompletableFuture<>();
  private final Buffer cumulation = Buffer.heap(16 * 1024);
  private final ArrayDeque<Buffer> pendingPlaintext = new ArrayDeque<>();
  private ByteBuffer appBuffer;
  private ByteBuffer netBuffer;
  private Cancellable timeout;
  private boolean started;
  private boolean handshakeDone;
  private boolean flushRequested;
  private boolean outboundClosed;
  private boolean failed;
  private boolean wroteAny;
  private boolean driving;
  private boolean redrive;
  private boolean closeAfterDrive;

  public SslHandler(final SSLEngine engine) {
    this(engine, Duration.ofSeconds(30));
  }

  public SslHandler(final SSLEngine engine, final Duration handshakeTimeout) {
    this.engine = engine;
    this.handshakeTimeout = handshakeTimeout;
    this.appBuffer = ByteBuffer.allocate(engine.getSession().getApplicationBufferSize());
    this.netBuffer = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
  }

  /** Completes when the handshake has finished, or fails with a {@link GleipnirTlsException}. */
  public CompletableFuture<SSLSession> handshakeFuture() {
    return handshakeFuture;
  }

  public SSLEngine engine() {
    return engine;
  }

  @Override
  public void handlerAdded(final ChannelContext ctx) {
    if (ctx.channel().isActive()) {
      start(ctx);
    }
  }

  @Override
  public void handlerRemoved(final ChannelContext ctx) {
    releasePending();
  }

  @Override
  public void channelActive(final ChannelContext ctx) {
    start(ctx);
    ctx.fireChannelActive();
  }

  @Override
  public void channelInactive(final ChannelContext ctx) {
    if (!handshakeDone) {
      handshakeFuture.completeExceptionally(
          new GleipnirTlsException("connection closed during TLS handshake"));
    }
    cancelTimeout();
    releasePending();
    try {
      engine.closeInbound();
    } catch (final SSLException e) {
      LOG.log(System.Logger.Level.DEBUG, "peer closed without close_notify: {0}", e.toString());
    }
    ctx.fireChannelInactive();
  }

  @Override
  public void channelRead(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Buffer incoming)) {
      ctx.fireChannelRead(msg);
      return;
    }
    try {
      if (!failed) {
        cumulation.writeBytes(incoming);
      }
    } finally {
      incoming.release();
    }
    drive(ctx);
  }

  @Override
  public void write(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Buffer plaintext)) {
      ctx.write(msg);
      return;
    }
    if (outboundClosed || failed) {
      plaintext.release();
      throw new GleipnirChannelException("write to closed channel");
    }
    pendingPlaintext.add(plaintext);
  }

  @Override
  public void flush(final ChannelContext ctx) {
    flushRequested = true;
    drive(ctx);
  }

  @Override
  public void close(final ChannelContext ctx) {
    if (driving) {
      closeAfterDrive = true;
      return;
    }
    if (!outboundClosed && !failed) {
      if (handshakeDone) {
        flushRequested = true;
        drive(ctx);
      } else {
        releasePending();
      }
      outboundClosed = true;
      engine.closeOutbound();
      drive(ctx);
    }
    ctx.close();
  }

  private void start(final ChannelContext ctx) {
    if (started) {
      return;
    }
    started = true;
    timeout =
        ctx.channel()
            .executor()
            .schedule(
                () -> {
                  if (!handshakeDone && !failed) {
                    fail(ctx, new GleipnirTimeoutException("TLS handshake timed out"));
                  }
                },
                handshakeTimeout.toMillis(),
                TimeUnit.MILLISECONDS);
    try {
      engine.beginHandshake();
    } catch (final SSLException e) {
      fail(ctx, e);
      return;
    }
    drive(ctx);
  }

  /** Runs the engine until it needs more input; reentrant calls are folded into the outer loop. */
  private void drive(final ChannelContext ctx) {
    if (driving) {
      redrive = true;
      return;
    }
    driving = true;
    try {
      do {
        redrive = false;
        driveOnce(ctx);
      } while (redrive && !failed);
    } finally {
      driving = false;
    }
    if (closeAfterDrive) {
      closeAfterDrive = false;
      close(ctx);
    }
  }

  private void driveOnce(final ChannelContext ctx) {
    try {
      boolean progress = true;
      while (progress && !failed) {
        progress =
            switch (engine.getHandshakeStatus()) {
              case NEED_TASK -> {
                runDelegatedTasks();
                yield true;
              }
              case NEED_WRAP -> wrapOnce(ctx, EMPTY);
              default -> unwrapOnce(ctx);
            };
      }
      if (!failed && handshakeDone && flushRequested) {
        wrapPending(ctx);
      }
      if (wroteAny) {
        wroteAny = false;
        ctx.flush();
      }
    } catch (final SSLException | RuntimeException e) {
      fail(ctx, e);
    }
  }

  private void runDelegatedTasks() {
    Runnable task;
    while ((task = engine.getDelegatedTask()) != null) {
      task.run();
    }
  }

  private boolean unwrapOnce(final ChannelContext ctx) throws SSLException {
    if (!cumulation.isReadable()) {
      return false;
    }
    appBuffer.clear();
    final HandshakeStatus before = engine.getHandshakeStatus();
    final SSLEngineResult result = engine.unwrap(cumulation.readableNioBuffer(), appBuffer);
    cumulation.skipBytes(result.bytesConsumed());
    switch (result.getStatus()) {
      case BUFFER_UNDERFLOW -> {
        return false;
      }
      case BUFFER_OVERFLOW -> {
        final int needed = engine.getSession().getApplicationBufferSize();
        appBuffer = ByteBuffer.allocate(Math.max(needed, appBuffer.capacity() * 2));
        return true;
      }
      case CLOSED -> {
        deliver(ctx);
        peerClosed(ctx);
        return false;
      }
      default -> {}
    }
    deliver(ctx);
    completeIfFinished(ctx, result);
    if (cumulation.readableBytes() == 0) {
      cumulation.clear();
    }
    return result.bytesConsumed() > 0
        || result.bytesProduced() > 0
        || engine.getHandshakeStatus() != before;
  }

  private void deliver(final ChannelContext ctx) {
    appBuffer.flip();
    if (appBuffer.hasRemaining()) {
      final Buffer plaintext = ctx.alloc().buffer(appBuffer.remaining());
      plaintext.writeBytes(appBuffer);
      ctx.fireChannelRead(plaintext);
    }
  }

  private boolean wrapOnce(final ChannelContext ctx, final ByteBuffer source) throws SSLException {
    netBuffer.clear();
    final HandshakeStatus before = engine.getHandshakeStatus();
    final SSLEngineResult result = engine.wrap(source, netBuffer);
    if (result.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
      final int needed = engine.getSession().getPacketBufferSize();
      netBuffer = ByteBuffer.allocate(Math.max(needed, netBuffer.capacity() * 2));
      return true;
    }
    netBuffer.flip();
    if (netBuffer.hasRemaining()) {
      final Buffer ciphertext = ctx.alloc().buffer(netBuffer.remaining());
      ciphertext.writeBytes(netBuffer);
      ctx.write(ciphertext);
      wroteAny = true;
    }
    completeIfFinished(ctx, result);
    return result.bytesProduced() > 0
        || result.bytesConsumed() > 0
        || engine.getHandshakeStatus() != before;
  }

  private void wrapPending(final ChannelContext ctx) throws SSLException {
    while (!pendingPlaintext.isEmpty()) {
      final Buffer plaintext = pendingPlaintext.peek();
      final ByteBuffer source = plaintext.readableNioBuffer();
      while (source.hasRemaining()) {
        final int before = source.remaining();
        final boolean progress = wrapOnce(ctx, source);
        plaintext.skipBytes(before - source.remaining());
        if (!progress && source.remaining() == before) {
          awaitEngine(ctx);
          return;
        }
      }
      pendingPlaintext.poll();
      plaintext.release();
    }
    flushRequested = false;
  }

  /** Called when wrapping stalls: either the engine needs input first, or it is closed. */
  private void awaitEngine(final ChannelContext ctx) {
    final HandshakeStatus status = engine.getHandshakeStatus();
    if (status == HandshakeStatus.NEED_UNWRAP || status == HandshakeStatus.NEED_TASK) {
      return;
    }
    releasePending();
    fail(ctx, new GleipnirChannelException("write to closed channel"));
  }

  private void completeIfFinished(final ChannelContext ctx, final SSLEngineResult result) {
    if (!handshakeDone && result.getHandshakeStatus() == HandshakeStatus.FINISHED) {
      handshakeDone = true;
      cancelTimeout();
      final SSLSession session = engine.getSession();
      handshakeFuture.complete(session);
      ctx.fireUserEventTriggered(new TlsHandshakeEvent(session));
    }
  }

  private void peerClosed(final ChannelContext ctx) throws SSLException {
    if (!outboundClosed) {
      outboundClosed = true;
      engine.closeOutbound();
    }
    while (engine.getHandshakeStatus() == HandshakeStatus.NEED_WRAP && wrapOnce(ctx, EMPTY)) {
      // emit our own close_notify before closing the transport
    }
    if (wroteAny) {
      wroteAny = false;
      ctx.flush();
    }
    ctx.close();
  }

  private void fail(final ChannelContext ctx, final Throwable cause) {
    if (failed) {
      return;
    }
    failed = true;
    cancelTimeout();
    final GleipnirTlsException failure =
        cause instanceof GleipnirTimeoutException
            ? new GleipnirTlsException("TLS handshake timed out", cause)
            : cause instanceof GleipnirTlsException tls
                ? tls
                : new GleipnirTlsException("TLS failure: " + cause.getMessage(), cause);
    handshakeFuture.completeExceptionally(failure);
    releasePending();
    sendAlert(ctx);
    ctx.fireExceptionCaught(failure);
    ctx.close();
  }

  private void sendAlert(final ChannelContext ctx) {
    try {
      for (int i = 0; i < 3 && engine.getHandshakeStatus() == HandshakeStatus.NEED_WRAP; i++) {
        wrapOnce(ctx, EMPTY);
      }
      if (wroteAny) {
        wroteAny = false;
        ctx.flush();
      }
    } catch (final SSLException | RuntimeException e) {
      LOG.log(System.Logger.Level.DEBUG, "could not send TLS alert: {0}", e.toString());
    }
  }

  private void releasePending() {
    Buffer pending;
    while ((pending = pendingPlaintext.poll()) != null) {
      pending.release();
    }
  }

  private void cancelTimeout() {
    if (timeout != null) {
      timeout.cancel();
      timeout = null;
    }
  }
}
