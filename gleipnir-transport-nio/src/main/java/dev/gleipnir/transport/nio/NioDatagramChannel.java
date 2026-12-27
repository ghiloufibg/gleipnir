package dev.gleipnir.transport.nio;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Datagram;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.util.concurrent.CompletableFuture;

/**
 * A UDP socket driven by an {@link EventLoop}. Datagrams are sent as soon as they are written; one
 * that the operating system has no room for is dropped, which is what UDP promises anyway.
 */
final class NioDatagramChannel extends AbstractChannel implements EventLoop.KeyHandler {

  private static final System.Logger LOG = System.getLogger(NioDatagramChannel.class.getName());
  private static final int MAX_DATAGRAM = 64 * 1024;
  private static final int MAX_READS_PER_WAKEUP = 64;

  private final DatagramChannel socket;
  private final EventLoop loop;
  private final CompletableFuture<Void> started = new CompletableFuture<>();
  private SelectionKey key;
  private boolean closed;

  NioDatagramChannel(
      final DatagramChannel socket, final TransportConfig config, final EventLoop loop) {
    super(config.allocator(), loop);
    this.socket = socket;
    this.loop = loop;
  }

  CompletableFuture<Void> started() {
    return started;
  }

  /** Registers the socket with the loop and announces the channel. Runs on the loop. */
  void register(final ChannelInitializer initializer) {
    try {
      socket.configureBlocking(false);
      initializer.initChannel(this);
      key = socket.register(loop.selector(), SelectionKey.OP_READ, this);
      fireChannelActive();
      started.complete(null);
    } catch (final IOException | RuntimeException e) {
      started.completeExceptionally(e);
      closeNow();
    }
  }

  @Override
  public void handle(final SelectionKey selected) {
    if (!selected.isValid() || !selected.isReadable()) {
      return;
    }
    for (int i = 0; i < MAX_READS_PER_WAKEUP; i++) {
      final ByteBuffer scratch = loop.readBuffer(MAX_DATAGRAM);
      final SocketAddress sender;
      try {
        sender = socket.receive(scratch);
      } catch (final IOException e) {
        LOG.log(System.Logger.Level.DEBUG, "receive failed: {0}", e.toString());
        closeNow();
        return;
      }
      if (sender == null) {
        return;
      }
      scratch.flip();
      final Buffer content = alloc().buffer(scratch.remaining());
      content.writeBytes(scratch);
      fireChannelRead(new Datagram(sender, content));
    }
  }

  @Override
  public SocketAddress remoteAddress() {
    return null;
  }

  @Override
  public SocketAddress localAddress() {
    try {
      return socket.getLocalAddress();
    } catch (final IOException e) {
      return null;
    }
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
      if (socket.send(bytes, datagram.peer()) != length) {
        LOG.log(
            System.Logger.Level.DEBUG,
            "datagram to {0} dropped: socket buffer full",
            datagram.peer());
      }
    } catch (final IOException e) {
      throw new GleipnirChannelException("send failed: " + e.getMessage(), e);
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
    if (key != null) {
      key.cancel();
    }
    try {
      socket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
    started.completeExceptionally(new GleipnirChannelException("datagram channel closed"));
    fireChannelInactive();
  }
}
