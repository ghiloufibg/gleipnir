package dev.gleipnir.transport.linux;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Datagram;
import dev.gleipnir.core.channel.TransportConfig;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * A UDP socket served through an {@link IoUringEventLoop}: one {@code recvmsg} is always in flight,
 * and every datagram is sent with its own {@code sendmsg} whose memory is freed on completion.
 */
final class IoUringDatagramChannel extends AbstractChannel implements IoUringEventLoop.Resource {

  private static final System.Logger LOG = System.getLogger(IoUringDatagramChannel.class.getName());
  private static final int MAX_DATAGRAM = 64 * 1024;
  private static final int MSGHDR_SIZE = 56;
  private static final int IOVEC_SIZE = 16;

  private final int fd;
  private final IoUringEventLoop loop;
  private final Arena arena = Arena.ofShared();
  private final CompletableFuture<Void> started = new CompletableFuture<>();
  private final MemorySegment header = arena.allocate(MSGHDR_SIZE, 8);
  private final MemorySegment vector = arena.allocate(IOVEC_SIZE, 8);
  private final MemorySegment peer = arena.allocate(Native.SOCKADDR_STORAGE_SIZE, 8);
  private final MemorySegment receiveBuffer = arena.allocate(MAX_DATAGRAM, 8);
  private long receiveOperation;
  private int inFlight;
  private boolean closed;
  private boolean released;
  private volatile SocketAddress local;

  IoUringDatagramChannel(final int fd, final TransportConfig config, final IoUringEventLoop loop) {
    super(config.allocator(), loop);
    this.fd = fd;
    this.loop = loop;
  }

  CompletableFuture<Void> started() {
    return started;
  }

  /** Announces the channel and starts receiving. Runs on the loop. */
  void register(final ChannelInitializer initializer) {
    try (Arena temporary = Arena.ofConfined()) {
      final MemorySegment storage = temporary.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final MemorySegment size = temporary.allocate(4);
      size.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getsockname(fd, storage, size) == 0) {
        local = Native.decode(storage);
      }
      initializer.initChannel(this);
      loop.track(this);
      fireChannelActive();
      started.complete(null);
      startReceive();
    } catch (final RuntimeException e) {
      started.completeExceptionally(e);
      closeNow();
    }
  }

  private void startReceive() {
    if (closed) {
      return;
    }
    vector.set(ValueLayout.JAVA_LONG, 0, receiveBuffer.address());
    vector.set(ValueLayout.JAVA_LONG, 8, MAX_DATAGRAM);
    header.fill((byte) 0);
    header.set(ValueLayout.JAVA_LONG, 0, peer.address());
    header.set(ValueLayout.JAVA_INT, 8, Native.SOCKADDR_STORAGE_SIZE);
    header.set(ValueLayout.JAVA_LONG, 16, vector.address());
    header.set(ValueLayout.JAVA_LONG, 24, 1L);
    inFlight++;
    receiveOperation = loop.recvmsg(fd, header, this::onReceive);
  }

  private void onReceive(final int result) {
    inFlight--;
    receiveOperation = 0;
    if (closed) {
      finishIfDone();
      return;
    }
    if (result >= 0) {
      final Buffer content = alloc().buffer(result);
      content.writeBytes(receiveBuffer.asSlice(0, result).asByteBuffer());
      fireChannelRead(new Datagram(Native.decode(peer), content));
      startReceive();
    } else if (result == -Native.EINTR || result == -Native.EAGAIN) {
      startReceive();
    } else {
      LOG.log(System.Logger.Level.DEBUG, "receive failed: {0}", Native.describe(result));
      closeNow();
    }
  }

  @Override
  public SocketAddress remoteAddress() {
    return null;
  }

  @Override
  public SocketAddress localAddress() {
    return local;
  }

  @Override
  protected void doWrite(final Buffer buffer) {
    buffer.release();
    throw new GleipnirChannelException("a datagram channel sends Datagram messages");
  }

  @Override
  protected void doWriteDatagram(final Datagram datagram) {
    try {
      if (closed) {
        throw new GleipnirChannelException("write to closed channel");
      }
      final ByteBuffer bytes = datagram.content().readableNioBuffer();
      final int length = bytes.remaining();
      final Arena operation = Arena.ofShared();
      final MemorySegment data = operation.allocate(Math.max(length, 1), 8);
      MemorySegment.copy(MemorySegment.ofBuffer(bytes), 0, data, 0, length);
      final MemorySegment name = operation.allocate(Native.SOCKADDR_STORAGE_SIZE, 8);
      final int nameLength = Native.encode(datagram.peer(), name);
      final MemorySegment iov = operation.allocate(IOVEC_SIZE, 8);
      iov.set(ValueLayout.JAVA_LONG, 0, data.address());
      iov.set(ValueLayout.JAVA_LONG, 8, length);
      final MemorySegment message = operation.allocate(MSGHDR_SIZE, 8);
      message.set(ValueLayout.JAVA_LONG, 0, name.address());
      message.set(ValueLayout.JAVA_INT, 8, nameLength);
      message.set(ValueLayout.JAVA_LONG, 16, iov.address());
      message.set(ValueLayout.JAVA_LONG, 24, 1L);
      inFlight++;
      loop.sendmsg(
          fd,
          message,
          result -> {
            inFlight--;
            operation.close();
            if (result < 0 && !closed) {
              LOG.log(
                  System.Logger.Level.DEBUG,
                  "datagram to {0} not sent: {1}",
                  datagram.peer(),
                  Native.describe(result));
            }
            finishIfDone();
          });
    } finally {
      datagram.content().release();
    }
  }

  @Override
  protected void doFlush() {
    // Datagrams are submitted as they are written.
  }

  @Override
  protected void doClose() {
    loop.execute(this::closeNow);
  }

  @Override
  public void closeNow() {
    if (closed) {
      return;
    }
    closed = true;
    if (receiveOperation != 0) {
      loop.cancel(receiveOperation);
    }
    started.completeExceptionally(new GleipnirChannelException("datagram channel closed"));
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
