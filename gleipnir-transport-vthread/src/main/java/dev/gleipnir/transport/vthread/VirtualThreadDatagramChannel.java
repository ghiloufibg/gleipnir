package dev.gleipnir.transport.vthread;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.ChannelExecutor;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.Datagram;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.CompletableFuture;

/** A UDP socket served by one virtual thread that blocks in {@code receive}. */
final class VirtualThreadDatagramChannel extends AbstractChannel {

  private static final System.Logger LOG =
      System.getLogger(VirtualThreadDatagramChannel.class.getName());
  private static final int MAX_DATAGRAM = 65_535;

  private final DatagramChannel socket;
  private volatile boolean closing;

  VirtualThreadDatagramChannel(
      final DatagramChannel socket, final TransportConfig config, final ChannelExecutor executor) {
    super(config.allocator(), executor);
    this.socket = socket;
  }

  void run(final ChannelInitializer initializer, final CompletableFuture<Void> started) {
    try {
      initializer.initChannel(this);
      fireChannelActive();
      started.complete(null);
      receiveLoop();
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.WARNING, "datagram channel failed", t);
      started.completeExceptionally(t);
    } finally {
      closeSocket();
      fireChannelInactive();
    }
  }

  private void receiveLoop() {
    final ByteBuffer scratch = ByteBuffer.allocate(MAX_DATAGRAM);
    while (!closing) {
      final SocketAddress sender;
      try {
        scratch.clear();
        sender = socket.receive(scratch);
      } catch (final IOException e) {
        if (!closing) {
          LOG.log(System.Logger.Level.DEBUG, "receive failed: {0}", e.toString());
        }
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
      if (closing) {
        throw new GleipnirChannelException("write to closed channel");
      }
      socket.send(datagram.content().readableNioBuffer(), datagram.peer());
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
    closeSocket();
  }

  private void closeSocket() {
    closing = true;
    try {
      socket.close();
    } catch (final IOException e) {
      LOG.log(System.Logger.Level.DEBUG, "close failed: {0}", e.toString());
    }
  }
}
