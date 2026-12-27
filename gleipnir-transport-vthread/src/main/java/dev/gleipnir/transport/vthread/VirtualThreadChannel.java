package dev.gleipnir.transport.vthread;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.AbstractChannel;
import dev.gleipnir.core.channel.ChannelExecutor;
import dev.gleipnir.core.channel.ChannelInitializer;
import dev.gleipnir.core.channel.IdleCloseHandler;
import dev.gleipnir.core.channel.IdleStateHandler;
import dev.gleipnir.core.channel.TransportConfig;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A connection served by one virtual thread that blocks on reads. Writes block the calling thread,
 * which is the backpressure mechanism of this transport.
 */
final class VirtualThreadChannel extends AbstractChannel {

  private static final System.Logger LOG = System.getLogger(VirtualThreadChannel.class.getName());

  private final Socket socket;
  private final InputStream in;
  private final OutputStream out;
  private final WritableByteChannel outChannel;
  private final TransportConfig config;
  private final ReentrantLock writeLock = new ReentrantLock();
  private volatile boolean closing;

  VirtualThreadChannel(
      final Socket socket, final TransportConfig config, final ChannelExecutor executor) {
    super(config.allocator(), executor);
    this.socket = socket;
    this.config = config;
    try {
      this.in = socket.getInputStream();
      this.out = socket.getOutputStream();
    } catch (final IOException e) {
      throw new GleipnirChannelException("cannot open socket streams", e);
    }
    this.outChannel = Channels.newChannel(out);
  }

  /**
   * Initializes the pipeline, announces the channel, then reads until the connection ends.
   * Completes {@code started} once the channel is active, or exceptionally if initialization fails.
   */
  void run(final ChannelInitializer initializer, final CompletableFuture<Void> started) {
    try {
      initializer.initChannel(this);
      if (config.hasIdleTimeout()) {
        pipeline().addFirst(new IdleCloseHandler());
        pipeline()
            .addFirst(
                new IdleStateHandler(
                    config.readIdleTimeout(), config.writeIdleTimeout(), config.allIdleTimeout()));
      }
      fireChannelActive();
      started.complete(null);
      readLoop();
    } catch (final Throwable t) {
      LOG.log(System.Logger.Level.WARNING, "connection failed", t);
      started.completeExceptionally(t);
    } finally {
      closeSocket();
      fireChannelInactive();
    }
  }

  private void readLoop() {
    final byte[] scratch = new byte[config.readBufferSize()];
    while (!closing) {
      final int count;
      try {
        count = in.read(scratch);
      } catch (final IOException e) {
        if (!closing) {
          LOG.log(System.Logger.Level.DEBUG, "read failed: {0}", e.toString());
        }
        return;
      }
      if (count < 0) {
        return;
      }
      final Buffer buffer = alloc().buffer(count);
      buffer.writeBytes(scratch, 0, count);
      fireChannelRead(buffer);
    }
  }

  @Override
  public SocketAddress remoteAddress() {
    return socket.getRemoteSocketAddress();
  }

  @Override
  public SocketAddress localAddress() {
    return socket.getLocalSocketAddress();
  }

  @Override
  protected void doWrite(final Buffer buffer) {
    writeLock.lock();
    try {
      if (closing) {
        throw new GleipnirChannelException("write to closed channel");
      }
      final ByteBuffer bytes = buffer.readableNioBuffer();
      while (bytes.hasRemaining()) {
        outChannel.write(bytes);
      }
    } catch (final IOException e) {
      closeSocket();
      throw new GleipnirChannelException("write failed: " + e.getMessage(), e);
    } finally {
      writeLock.unlock();
      buffer.release();
    }
  }

  @Override
  protected void doFlush() {
    writeLock.lock();
    try {
      if (!closing) {
        out.flush();
      }
    } catch (final IOException e) {
      closeSocket();
      throw new GleipnirChannelException("flush failed: " + e.getMessage(), e);
    } finally {
      writeLock.unlock();
    }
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
