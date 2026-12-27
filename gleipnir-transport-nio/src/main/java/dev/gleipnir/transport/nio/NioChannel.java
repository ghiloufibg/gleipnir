package dev.gleipnir.transport.nio;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.IdleCloseHandler;
import dev.gleipnir.core.channel.IdleStateHandler;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.channel.WriteBufferWaterMarks;
import java.io.IOException;
import java.net.SocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A connection driven by an {@link EventLoop}. Everything here runs on the loop thread: reads fire
 * the pipeline, writes are queued and flushed as the socket accepts them, and the outbound queue
 * size drives the writability flag.
 */
final class NioChannel extends AbstractChannel implements EventLoop.KeyHandler {

  private static final System.Logger LOG = System.getLogger(NioChannel.class.getName());
  private static final long FLUSH_BEFORE_CLOSE_SECONDS = 30;

  private final SocketChannel socket;
  private final TransportConfig config;
  private final EventLoop loop;
  private final ArrayDeque<Buffer> outbound = new ArrayDeque<>();
  private final CompletableFuture<Void> connected = new CompletableFuture<>();
  private SelectionKey key;
  private long pendingBytes;
  private boolean closed;
  private boolean closeAfterFlush;
  private Cancellable forcedClose;
  private volatile SocketAddress remote;
  private volatile SocketAddress local;

  NioChannel(final SocketChannel socket, final TransportConfig config, final EventLoop loop) {
    super(config.allocator(), loop);
    this.socket = socket;
    this.config = config;
    this.loop = loop;
  }

  /** Completes when the channel is active, or fails if the connection could not be made. */
  CompletableFuture<Void> connected() {
    return connected;
  }

  /** Registers an already connected socket and announces the channel. Runs on the loop. */
  void adopt(final ChannelInitializer initializer) {
    try {
      socket.configureBlocking(false);
      socket.setOption(StandardSocketOptions.TCP_NODELAY, config.tcpNoDelay());
      prepare(initializer, 0);
      activate();
    } catch (final IOException | RuntimeException e) {
      closeNow();
      throw new GleipnirChannelException("cannot register channel", e);
    }
  }

  /** Starts a non-blocking connect; {@link #connected()} reports the result. Runs on the loop. */
  void connect(final SocketAddress address, final ChannelInitializer initializer) {
    try {
      socket.configureBlocking(false);
      socket.setOption(StandardSocketOptions.TCP_NODELAY, config.tcpNoDelay());
      if (socket.connect(address)) {
        prepare(initializer, 0);
        activate();
      } else {
        prepare(initializer, SelectionKey.OP_CONNECT);
      }
    } catch (final IOException | RuntimeException e) {
      connected.completeExceptionally(new GleipnirChannelException("cannot connect: " + e, e));
      closeNow();
    }
  }

  /** Closes the channel from any thread. */
  void failAndClose(final Throwable cause) {
    connected.completeExceptionally(cause);
    loop.execute(this::closeNow);
  }

  private void prepare(final ChannelInitializer initializer, final int ops) throws IOException {
    initializer.initChannel(this);
    if (config.hasIdleTimeout()) {
      pipeline().addFirst(new IdleCloseHandler());
      pipeline()
          .addFirst(
              new IdleStateHandler(
                  config.readIdleTimeout(), config.writeIdleTimeout(), config.allIdleTimeout()));
    }
    key = socket.register(loop.selector(), ops, this);
  }

  private void activate() {
    try {
      remote = socket.getRemoteAddress();
      local = socket.getLocalAddress();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "cannot read socket addresses: {0}", e.toString());
    }
    fireChannelActive();
    connected.complete(null);
    if (!closed) {
      key.interestOps(key.interestOps() | SelectionKey.OP_READ);
    }
  }

  @Override
  public void handle(final SelectionKey selected) {
    try {
      final int ready = selected.readyOps();
      if ((ready & SelectionKey.OP_CONNECT) != 0) {
        finishConnect();
      }
      if ((ready & SelectionKey.OP_WRITE) != 0) {
        flushQueue();
      }
      if ((ready & SelectionKey.OP_READ) != 0 && !closed) {
        read();
      }
    } catch (final CancelledKeyException e) {
      closeNow();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "I/O failure, closing channel: {0}", e.toString());
      closeNow();
    }
  }

  private void finishConnect() {
    try {
      if (socket.finishConnect()) {
        key.interestOps(key.interestOps() & ~SelectionKey.OP_CONNECT);
        activate();
      }
    } catch (final IOException e) {
      connected.completeExceptionally(new GleipnirChannelException("cannot connect: " + e, e));
      closeNow();
    }
  }

  private void read() throws IOException {
    final ByteBuffer scratch = loop.readBuffer(config.readBufferSize());
    final int count = socket.read(scratch);
    if (count < 0) {
      closeNow();
      return;
    }
    if (count == 0) {
      return;
    }
    scratch.flip();
    final Buffer buffer = alloc().buffer(count);
    buffer.writeBytes(scratch);
    fireChannelRead(buffer);
  }

  @Override
  public SocketAddress remoteAddress() {
    return remote;
  }

  @Override
  public SocketAddress localAddress() {
    return local;
  }

  @Override
  protected void doWrite(final Buffer buffer) {
    if (closed || closeAfterFlush) {
      buffer.release();
      throw new GleipnirChannelException("write to closed channel");
    }
    outbound.add(buffer);
    pendingBytes += buffer.readableBytes();
    updateWritability();
  }

  @Override
  protected void doFlush() {
    try {
      flushQueue();
    } catch (final IOException e) {
      closeNow();
      throw new GleipnirChannelException("write failed: " + e.getMessage(), e);
    }
  }

  @Override
  protected void doClose() {
    if (closed || closeAfterFlush) {
      return;
    }
    if (outbound.isEmpty()) {
      closeNow();
      return;
    }
    closeAfterFlush = true;
    doFlush();
    if (!closed) {
      forcedClose = schedule(this::closeNow, FLUSH_BEFORE_CLOSE_SECONDS, TimeUnit.SECONDS);
    }
  }

  /** Writes queued buffers until the socket stops accepting; then waits for OP_WRITE. */
  private void flushQueue() throws IOException {
    if (closed) {
      return;
    }
    while (!outbound.isEmpty()) {
      final Buffer head = outbound.peek();
      final int written = socket.write(head.readableNioBuffer());
      if (written > 0) {
        head.skipBytes(written);
        pendingBytes -= written;
      }
      if (head.isReadable()) {
        setWriteInterest(true);
        updateWritability();
        return;
      }
      outbound.poll();
      head.release();
    }
    setWriteInterest(false);
    updateWritability();
    if (closeAfterFlush) {
      closeNow();
    }
  }

  private void setWriteInterest(final boolean enabled) {
    if (key == null || !key.isValid()) {
      return;
    }
    final int ops = key.interestOps();
    key.interestOps(enabled ? ops | SelectionKey.OP_WRITE : ops & ~SelectionKey.OP_WRITE);
  }

  private void updateWritability() {
    final WriteBufferWaterMarks marks = config.waterMarks();
    if (isWritable() && pendingBytes > marks.high()) {
      setWritable(false);
    } else if (!isWritable() && pendingBytes < marks.low()) {
      setWritable(true);
    }
  }

  @Override
  public void closeNow() {
    if (closed) {
      return;
    }
    closed = true;
    if (forcedClose != null) {
      forcedClose.cancel();
    }
    try {
      if (key != null) {
        key.cancel();
      }
      socket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
    for (final Buffer pending : outbound) {
      pending.release();
    }
    outbound.clear();
    pendingBytes = 0;
    connected.completeExceptionally(new GleipnirChannelException("channel closed"));
    fireChannelInactive();
  }

  private Cancellable schedule(final Runnable task, final long delay, final TimeUnit unit) {
    return loop.schedule(task, delay, unit);
  }
}
