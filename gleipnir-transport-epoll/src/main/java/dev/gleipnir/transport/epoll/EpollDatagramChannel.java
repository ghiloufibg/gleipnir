package dev.gleipnir.transport.epoll;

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
 * A UDP socket driven by an {@link EpollEventLoop}. Datagrams are sent as soon as they are written;
 * one that the operating system has no room for is dropped, which is what UDP promises anyway.
 */
final class EpollDatagramChannel extends AbstractChannel implements EpollEventLoop.FdHandler {

  private static final System.Logger LOG = System.getLogger(EpollDatagramChannel.class.getName());
  private static final int MAX_READS_PER_WAKEUP = 64;

  private final int fd;
  private final EpollEventLoop loop;
  private final CompletableFuture<Void> started = new CompletableFuture<>();
  private final Arena arena = Arena.ofShared();
  private final MemorySegment peerStorage = arena.allocate(Native.SOCKADDR_STORAGE_SIZE);
  private final MemorySegment peerLength = arena.allocate(4);
  private volatile SocketAddress local;
  private boolean closed;

  EpollDatagramChannel(final int fd, final TransportConfig config, final EpollEventLoop loop) {
    super(config.allocator(), loop);
    this.fd = fd;
    this.loop = loop;
  }

  CompletableFuture<Void> started() {
    return started;
  }

  /** Registers the socket with the loop and announces the channel. Runs on the loop. */
  void register(final ChannelInitializer initializer) {
    try (Arena temporary = Arena.ofConfined()) {
      final MemorySegment storage = temporary.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final MemorySegment size = temporary.allocate(4);
      size.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      if (Native.getsockname(fd, storage, size) == 0) {
        local = Native.decode(storage);
      }
      initializer.initChannel(this);
      loop.attach(fd, this);
      loop.register(fd, Native.EPOLLIN);
      fireChannelActive();
      started.complete(null);
    } catch (final RuntimeException e) {
      started.completeExceptionally(e);
      closeNow();
    }
  }

  @Override
  public void handle(final int events) {
    if ((events & Native.EPOLLERR) != 0) {
      Native.getIntOption(fd, Native.SOL_SOCKET, Native.SO_ERROR);
    }
    final MemorySegment scratch = loop.scratch();
    for (int i = 0; i < MAX_READS_PER_WAKEUP && !closed; i++) {
      peerLength.set(ValueLayout.JAVA_INT, 0, Native.SOCKADDR_STORAGE_SIZE);
      final long count =
          Native.recvfrom(fd, scratch, EpollEventLoop.READ_BUFFER_SIZE, peerStorage, peerLength);
      if (count == -Native.EAGAIN) {
        return;
      }
      if (count < 0) {
        LOG.log(System.Logger.Level.DEBUG, "receive failed: {0}", Native.describe((int) count));
        return;
      }
      final Buffer content = alloc().buffer((int) count);
      content.writeBytes(scratch.asSlice(0, count).asByteBuffer());
      fireChannelRead(new Datagram(Native.decode(peerStorage), content));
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
    try (Arena temporary = Arena.ofConfined()) {
      if (closed) {
        throw new GleipnirChannelException("write to closed channel");
      }
      final ByteBuffer bytes = datagram.content().readableNioBuffer();
      final int length = bytes.remaining();
      final MemorySegment scratch = loop.scratch();
      MemorySegment.copy(MemorySegment.ofBuffer(bytes), 0, scratch, 0, length);
      final MemorySegment target = temporary.allocate(Native.SOCKADDR_STORAGE_SIZE);
      final int targetLength = Native.encode(datagram.peer(), target);
      final long sent = Native.sendto(fd, scratch, length, target, targetLength);
      if (sent == -Native.EAGAIN) {
        LOG.log(
            System.Logger.Level.DEBUG,
            "datagram to {0} dropped: socket buffer full",
            datagram.peer());
      } else if (sent < 0) {
        throw new GleipnirChannelException("send failed: " + Native.describe((int) sent));
      }
    } finally {
      datagram.content().release();
    }
  }

  @Override
  protected void doFlush() {
    // Datagrams are sent as they are written.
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
    loop.deregister(fd);
    Native.close(fd);
    arena.close();
    started.completeExceptionally(new GleipnirChannelException("datagram channel closed"));
    fireChannelInactive();
  }
}
