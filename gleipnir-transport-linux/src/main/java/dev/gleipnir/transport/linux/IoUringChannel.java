package dev.gleipnir.transport.linux;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.Cancellable;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.IdleCloseHandler;
import dev.gleipnir.core.channel.IdleStateHandler;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.channel.WriteBufferWaterMarks;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A TCP connection served through an {@link IoUringEventLoop}. One receive is always in flight; at
 * most one send is in flight, taking the next chunk of the outbound queue when the previous one
 * completes. The socket and its native buffers are released when the last in-flight operation has
 * completed after the channel closed.
 */
final class IoUringChannel extends AbstractChannel implements IoUringEventLoop.Resource {

  private static final System.Logger LOG = System.getLogger(IoUringChannel.class.getName());
  private static final long FLUSH_BEFORE_CLOSE_SECONDS = 30;
  private static final int SEND_CHUNK = 64 * 1024;
  private static final int MAX_READ_BUFFER = 64 * 1024;

  private final int fd;
  private final TransportConfig config;
  private final IoUringEventLoop loop;
  private final Arena arena = Arena.ofShared();
  private final ArrayDeque<Buffer> outbound = new ArrayDeque<>();
  private final CompletableFuture<Void> connected = new CompletableFuture<>();
  private MemorySegment receiveBuffer;
  private MemorySegment sendBuffer;
  private MemorySegment connectAddress;
  private long pendingBytes;
  private long connectOperation;
  private int inFlight;
  private boolean sending;
  private boolean closed;
  private boolean closeAfterFlush;
  private boolean released;
  private Cancellable forcedClose;
  private volatile SocketAddress remote;
  private volatile SocketAddress local;

  IoUringChannel(final int fd, final TransportConfig config, final IoUringEventLoop loop) {
    super(config.allocator(), loop);
    this.fd = fd;
    this.config = config;
    this.loop = loop;
  }

  CompletableFuture<Void> connected() {
    return connected;
  }

  /** Starts serving an accepted socket. Runs on the loop. */
  void adopt(final ChannelInitializer initializer) {
    try {
      Native.setIntOption(fd, Native.IPPROTO_TCP, Native.TCP_NODELAY, config.tcpNoDelay() ? 1 : 0);
      prepare(initializer);
      activate();
    } catch (final RuntimeException e) {
      closeNow();
      throw new GleipnirChannelException("cannot register channel", e);
    }
  }

  /** Starts connecting; {@link #connected()} reports the result. Runs on the loop. */
  void connect(final SocketAddress address, final ChannelInitializer initializer) {
    try {
      Native.setIntOption(fd, Native.IPPROTO_TCP, Native.TCP_NODELAY, config.tcpNoDelay() ? 1 : 0);
      connectAddress = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final int length = Native.encode(address, connectAddress);
      prepare(initializer);
      loop.track(this);
      inFlight++;
      connectOperation = loop.connect(fd, connectAddress, length, this::onConnect);
    } catch (final RuntimeException e) {
      connected.completeExceptionally(new GleipnirChannelException("cannot connect: " + e, e));
      closeNow();
    }
  }

  /** Closes the channel from any thread. */
  void failAndClose(final Throwable cause) {
    connected.completeExceptionally(cause);
    loop.execute(this::closeNow);
  }

  private void onConnect(final int result) {
    inFlight--;
    connectOperation = 0;
    if (closed) {
      finishIfDone();
      return;
    }
    if (result < 0) {
      connected.completeExceptionally(
          new GleipnirChannelException("cannot connect: " + Native.describe(result)));
      closeNow();
      return;
    }
    activate();
  }

  private void prepare(final ChannelInitializer initializer) {
    initializer.initChannel(this);
    if (config.hasIdleTimeout()) {
      pipeline().addFirst(new IdleCloseHandler());
      pipeline()
          .addFirst(
              new IdleStateHandler(
                  config.readIdleTimeout(), config.writeIdleTimeout(), config.allIdleTimeout()));
    }
  }

  private void activate() {
    try (Arena temporary = Arena.ofConfined()) {
      final MemorySegment address = temporary.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final MemorySegment length = temporary.allocate(4);
      length.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getpeername(fd, address, length) == 0) {
        remote = Native.decode(address);
      }
      length.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getsockname(fd, address, length) == 0) {
        local = Native.decode(address);
      }
    }
    receiveBuffer = arena.allocate(Math.min(config.readBufferSize(), MAX_READ_BUFFER), 8);
    loop.track(this);
    fireChannelActive();
    connected.complete(null);
    startReceive();
  }

  private void startReceive() {
    if (closed) {
      return;
    }
    inFlight++;
    loop.recv(fd, receiveBuffer, (int) receiveBuffer.byteSize(), this::onReceive);
  }

  private void onReceive(final int result) {
    inFlight--;
    if (closed) {
      finishIfDone();
      return;
    }
    if (result > 0) {
      final Buffer buffer = alloc().buffer(result);
      buffer.writeBytes(receiveBuffer.asSlice(0, result).asByteBuffer());
      fireChannelRead(buffer);
      startReceive();
    } else if (result == -Native.EINTR || result == -Native.EAGAIN) {
      startReceive();
    } else {
      closeNow();
    }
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
    sendNext();
  }

  @Override
  protected void doClose() {
    if (closed || closeAfterFlush) {
      return;
    }
    if (outbound.isEmpty() && !sending) {
      closeNow();
      return;
    }
    closeAfterFlush = true;
    sendNext();
    if (!closed) {
      forcedClose = loop.schedule(this::closeNow, FLUSH_BEFORE_CLOSE_SECONDS, TimeUnit.SECONDS);
    }
  }

  /** Submits the next chunk of the outbound queue unless a send is already in flight. */
  private void sendNext() {
    if (closed || sending) {
      return;
    }
    if (outbound.isEmpty()) {
      if (closeAfterFlush) {
        closeNow();
      }
      return;
    }
    while (!outbound.isEmpty() && !outbound.peek().isReadable()) {
      outbound.poll().release();
    }
    if (outbound.isEmpty()) {
      sendNext();
      return;
    }
    if (sendBuffer == null) {
      sendBuffer = arena.allocate(SEND_CHUNK, 8);
    }
    final Buffer head = outbound.peek();
    final ByteBuffer bytes = head.readableNioBuffer();
    final int length = Math.min(bytes.remaining(), SEND_CHUNK);
    MemorySegment.copy(MemorySegment.ofBuffer(bytes), 0, sendBuffer, 0, length);
    sending = true;
    inFlight++;
    loop.send(fd, sendBuffer, length, this::onSend);
  }

  private void onSend(final int result) {
    inFlight--;
    sending = false;
    if (closed) {
      finishIfDone();
      return;
    }
    if (result < 0) {
      if (result != -Native.EINTR && result != -Native.EAGAIN) {
        LOG.log(System.Logger.Level.DEBUG, "send failed: {0}", Native.describe(result));
        closeNow();
        return;
      }
    } else {
      final Buffer head = outbound.peek();
      head.skipBytes(result);
      pendingBytes -= result;
      if (!head.isReadable()) {
        outbound.poll();
        head.release();
      }
    }
    updateWritability();
    sendNext();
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
    // Wakes the receive and any send that is waiting on a stalled peer.
    Native.shutdownBoth(fd);
    if (connectOperation != 0) {
      loop.cancel(connectOperation);
    }
    for (final Buffer pending : outbound) {
      pending.release();
    }
    outbound.clear();
    pendingBytes = 0;
    connected.completeExceptionally(new GleipnirChannelException("channel closed"));
    loop.untrack(this);
    fireChannelInactive();
    finishIfDone();
  }

  private void finishIfDone() {
    if (closed && inFlight == 0 && !released) {
      released = true;
      Native.close(fd);
      arena.close();
    }
  }
}
