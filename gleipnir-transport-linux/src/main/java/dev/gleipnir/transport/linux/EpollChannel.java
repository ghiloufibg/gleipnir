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
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A TCP connection driven by an {@link EpollEventLoop}. Everything here runs on the loop thread:
 * reads fire the pipeline, writes are queued and flushed as the socket accepts them, and the
 * outbound queue size drives the writability flag.
 */
final class EpollChannel extends AbstractChannel implements EpollEventLoop.FdHandler {

  private static final System.Logger LOG = System.getLogger(EpollChannel.class.getName());
  private static final long FLUSH_BEFORE_CLOSE_SECONDS = 30;
  private static final int BASE_INTEREST = Native.EPOLLIN | Native.EPOLLRDHUP;

  private final int fd;
  private final TransportConfig config;
  private final EpollEventLoop loop;
  private final ArrayDeque<Buffer> outbound = new ArrayDeque<>();
  private final CompletableFuture<Void> connected = new CompletableFuture<>();
  private long pendingBytes;
  private int interest;
  private boolean connecting;
  private boolean closed;
  private boolean closeAfterFlush;
  private Cancellable forcedClose;
  private volatile java.net.SocketAddress remote;
  private volatile java.net.SocketAddress local;

  EpollChannel(final int fd, final TransportConfig config, final EpollEventLoop loop) {
    super(config.allocator(), loop);
    this.fd = fd;
    this.config = config;
    this.loop = loop;
  }

  /** Completes when the channel is active, or fails if the connection could not be made. */
  CompletableFuture<Void> connected() {
    return connected;
  }

  /** Registers an accepted socket and announces the channel. Runs on the loop. */
  void adopt(final ChannelInitializer initializer) {
    try {
      Native.setIntOption(fd, Native.IPPROTO_TCP, Native.TCP_NODELAY, config.tcpNoDelay() ? 1 : 0);
      prepare(initializer);
      loop.attach(fd, this);
      activate();
    } catch (final RuntimeException e) {
      closeNow();
      throw new GleipnirChannelException("cannot register channel", e);
    }
  }

  /** Starts a non-blocking connect; {@link #connected()} reports the result. Runs on the loop. */
  void connect(final SocketAddress address, final ChannelInitializer initializer) {
    try (Arena arena = Arena.ofConfined()) {
      Native.setIntOption(fd, Native.IPPROTO_TCP, Native.TCP_NODELAY, config.tcpNoDelay() ? 1 : 0);
      final MemorySegment target = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final int length = Native.encode(address, target);
      final int result = Native.connect(fd, target, length);
      prepare(initializer);
      loop.attach(fd, this);
      if (result == 0) {
        activate();
      } else if (result == -Native.EINPROGRESS) {
        connecting = true;
        interest = Native.EPOLLOUT;
        loop.register(fd, interest);
      } else {
        throw new GleipnirChannelException("connect failed: " + Native.describe(result));
      }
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
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment address = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final MemorySegment length = arena.allocate(4);
      length.set(java.lang.foreign.ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getpeername(fd, address, length) == 0) {
        remote = Native.decode(address);
      }
      length.set(java.lang.foreign.ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getsockname(fd, address, length) == 0) {
        local = Native.decode(address);
      }
    }
    interest = BASE_INTEREST;
    if (connecting) {
      connecting = false;
      loop.modify(fd, interest);
    } else {
      loop.register(fd, interest);
    }
    fireChannelActive();
    connected.complete(null);
  }

  @Override
  public void handle(final int events) {
    if (closed) {
      return;
    }
    if (connecting) {
      finishConnect();
      return;
    }
    if ((events & Native.EPOLLERR) != 0) {
      closeNow();
      return;
    }
    if ((events & Native.EPOLLOUT) != 0) {
      flushQueue();
    }
    if ((events & (Native.EPOLLIN | Native.EPOLLHUP | Native.EPOLLRDHUP)) != 0 && !closed) {
      read();
    }
  }

  private void finishConnect() {
    final int error = Native.getIntOption(fd, Native.SOL_SOCKET, Native.SO_ERROR);
    if (error != 0) {
      connected.completeExceptionally(
          new GleipnirChannelException("cannot connect: " + Native.describe(-Math.abs(error))));
      closeNow();
      return;
    }
    activate();
  }

  private void read() {
    final MemorySegment scratch = loop.scratch();
    final int limit = Math.min(config.readBufferSize(), EpollEventLoop.READ_BUFFER_SIZE);
    final long count = Native.recv(fd, scratch, limit);
    if (count == -Native.EAGAIN || count == -Native.EINTR) {
      return;
    }
    if (count <= 0) {
      closeNow();
      return;
    }
    final Buffer buffer = alloc().buffer((int) count);
    buffer.writeBytes(scratch.asSlice(0, count).asByteBuffer());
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
    flushQueue();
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
      forcedClose = loop.schedule(this::closeNow, FLUSH_BEFORE_CLOSE_SECONDS, TimeUnit.SECONDS);
    }
  }

  /** Writes queued buffers until the socket stops accepting; then waits for EPOLLOUT. */
  private void flushQueue() {
    if (closed || connecting) {
      return;
    }
    final MemorySegment scratch = loop.scratch();
    while (!outbound.isEmpty()) {
      final Buffer head = outbound.peek();
      final ByteBuffer bytes = head.readableNioBuffer();
      final int length = Math.min(bytes.remaining(), EpollEventLoop.READ_BUFFER_SIZE);
      MemorySegment.copy(MemorySegment.ofBuffer(bytes), 0, scratch, 0, length);
      final long written = Native.send(fd, scratch, length);
      if (written == -Native.EAGAIN || written == -Native.EINTR) {
        setWriteInterest(true);
        updateWritability();
        return;
      }
      if (written < 0) {
        LOG.log(System.Logger.Level.DEBUG, "send failed: {0}", Native.describe((int) written));
        closeNow();
        return;
      }
      head.skipBytes((int) written);
      pendingBytes -= written;
      if (head.isReadable()) {
        if (written < length) {
          setWriteInterest(true);
          updateWritability();
          return;
        }
        continue;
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
    if (closed) {
      return;
    }
    final int wanted = enabled ? BASE_INTEREST | Native.EPOLLOUT : BASE_INTEREST;
    if (wanted != interest) {
      interest = wanted;
      loop.modify(fd, interest);
    }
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
    loop.deregister(fd);
    Native.close(fd);
    for (final Buffer pending : outbound) {
      pending.release();
    }
    outbound.clear();
    pendingBytes = 0;
    connected.completeExceptionally(new GleipnirChannelException("channel closed"));
    fireChannelInactive();
  }
}
