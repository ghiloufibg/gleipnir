package dev.gleipnir.core.channel;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.Buffer;

/**
 * Doubly linked handler chain with a head that talks to the transport and a tail that cleans up.
 */
final class DefaultChannelPipeline implements ChannelPipeline {

  private static final System.Logger LOG = System.getLogger(DefaultChannelPipeline.class.getName());

  private final AbstractChannel channel;
  private final Node head;
  private final Node tail;

  DefaultChannelPipeline(final AbstractChannel channel) {
    this.channel = channel;
    head = new Node(new HeadHandler());
    tail = new Node(new TailHandler());
    head.next = tail;
    tail.prev = head;
  }

  @Override
  public ChannelPipeline addFirst(final ChannelHandler handler) {
    final Node node = new Node(handler);
    synchronized (this) {
      link(node, head, head.next);
    }
    node.handlerAdded();
    return this;
  }

  @Override
  public ChannelPipeline addLast(final ChannelHandler handler) {
    final Node node = new Node(handler);
    synchronized (this) {
      link(node, tail.prev, tail);
    }
    node.handlerAdded();
    return this;
  }

  @Override
  public ChannelPipeline addBefore(final ChannelHandler existing, final ChannelHandler handler) {
    final Node node = new Node(handler);
    synchronized (this) {
      final Node anchor = find(existing);
      link(node, anchor.prev, anchor);
    }
    node.handlerAdded();
    return this;
  }

  @Override
  public ChannelPipeline addAfter(final ChannelHandler existing, final ChannelHandler handler) {
    final Node node = new Node(handler);
    synchronized (this) {
      final Node anchor = find(existing);
      link(node, anchor, anchor.next);
    }
    node.handlerAdded();
    return this;
  }

  @Override
  public ChannelPipeline remove(final ChannelHandler handler) {
    final Node node;
    synchronized (this) {
      node = findOrNull(handler);
      if (node == null) {
        return this;
      }
      node.prev.next = node.next;
      node.next.prev = node.prev;
    }
    node.handlerRemoved();
    return this;
  }

  @Override
  public <T extends ChannelHandler> T get(final Class<T> type) {
    for (Node n = head.next; n != tail; n = n.next) {
      if (type.isInstance(n.handler)) {
        return type.cast(n.handler);
      }
    }
    return null;
  }

  void fireChannelActive() {
    head.invokeChannelActive();
  }

  void fireChannelInactive() {
    head.invokeChannelInactive();
  }

  void fireChannelRead(final Object msg) {
    head.invokeChannelRead(msg);
  }

  void fireChannelWritabilityChanged() {
    head.invokeChannelWritabilityChanged();
  }

  void fireUserEventTriggered(final Object event) {
    head.invokeUserEventTriggered(event);
  }

  void fireExceptionCaught(final Throwable cause) {
    head.invokeExceptionCaught(cause);
  }

  void write(final Object msg) {
    tail.invokeWrite(msg);
  }

  void flush() {
    tail.invokeFlush();
  }

  void close() {
    tail.invokeClose();
  }

  private void link(final Node node, final Node before, final Node after) {
    node.prev = before;
    node.next = after;
    before.next = node;
    after.prev = node;
  }

  private Node find(final ChannelHandler handler) {
    final Node node = findOrNull(handler);
    if (node == null) {
      throw new GleipnirChannelException("handler not in pipeline: " + handler);
    }
    return node;
  }

  private Node findOrNull(final ChannelHandler handler) {
    for (Node n = head.next; n != tail; n = n.next) {
      if (n.handler == handler) {
        return n;
      }
    }
    return null;
  }

  private final class Node implements ChannelContext {
    private final ChannelHandler handler;
    private volatile Node prev;
    private volatile Node next;

    Node(final ChannelHandler handler) {
      this.handler = handler;
    }

    @Override
    public Channel channel() {
      return channel;
    }

    @Override
    public ChannelHandler handler() {
      return handler;
    }

    @Override
    public ChannelContext fireChannelActive() {
      next.invokeChannelActive();
      return this;
    }

    @Override
    public ChannelContext fireChannelInactive() {
      next.invokeChannelInactive();
      return this;
    }

    @Override
    public ChannelContext fireChannelRead(final Object msg) {
      next.invokeChannelRead(msg);
      return this;
    }

    @Override
    public ChannelContext fireChannelWritabilityChanged() {
      next.invokeChannelWritabilityChanged();
      return this;
    }

    @Override
    public ChannelContext fireUserEventTriggered(final Object event) {
      next.invokeUserEventTriggered(event);
      return this;
    }

    @Override
    public ChannelContext fireExceptionCaught(final Throwable cause) {
      next.invokeExceptionCaught(cause);
      return this;
    }

    @Override
    public ChannelContext write(final Object msg) {
      prev.invokeWrite(msg);
      return this;
    }

    @Override
    public ChannelContext flush() {
      prev.invokeFlush();
      return this;
    }

    @Override
    public ChannelContext close() {
      prev.invokeClose();
      return this;
    }

    void handlerAdded() {
      try {
        handler.handlerAdded(this);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void handlerRemoved() {
      try {
        handler.handlerRemoved(this);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeChannelActive() {
      try {
        handler.channelActive(this);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeChannelInactive() {
      try {
        handler.channelInactive(this);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeChannelRead(final Object msg) {
      try {
        handler.channelRead(this, msg);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeChannelWritabilityChanged() {
      try {
        handler.channelWritabilityChanged(this);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeUserEventTriggered(final Object event) {
      try {
        handler.userEventTriggered(this, event);
      } catch (final Throwable t) {
        invokeExceptionCaught(t);
      }
    }

    void invokeExceptionCaught(final Throwable cause) {
      try {
        handler.exceptionCaught(this, cause);
      } catch (final Throwable t) {
        LOG.log(System.Logger.Level.WARNING, "exceptionCaught handler failed", t);
      }
    }

    void invokeWrite(final Object msg) {
      handler.write(this, msg);
    }

    void invokeFlush() {
      handler.flush(this);
    }

    void invokeClose() {
      handler.close(this);
    }
  }

  private final class HeadHandler implements ChannelHandler {

    @Override
    public void write(final ChannelContext ctx, final Object msg) {
      if (msg instanceof Datagram datagram) {
        if (!channel.isActive()) {
          datagram.content().release();
          throw new GleipnirChannelException("write to closed channel");
        }
        channel.doWriteDatagram(datagram);
        return;
      }
      if (!(msg instanceof Buffer buffer)) {
        throw new GleipnirChannelException(
            "unsupported outbound message "
                + msg.getClass().getName()
                + "; add an encoder that produces Buffer");
      }
      if (!channel.isActive()) {
        buffer.release();
        throw new GleipnirChannelException("write to closed channel");
      }
      channel.doWrite(buffer);
    }

    @Override
    public void flush(final ChannelContext ctx) {
      channel.doFlush();
    }

    @Override
    public void close(final ChannelContext ctx) {
      channel.doClose();
    }
  }

  private final class TailHandler implements ChannelHandler {

    @Override
    public void channelActive(final ChannelContext ctx) {}

    @Override
    public void channelInactive(final ChannelContext ctx) {}

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      LOG.log(
          System.Logger.Level.DEBUG,
          "discarded unhandled inbound message {0}",
          msg.getClass().getName());
      if (msg instanceof Buffer buffer) {
        buffer.release();
      }
    }

    @Override
    public void channelWritabilityChanged(final ChannelContext ctx) {}

    @Override
    public void userEventTriggered(final ChannelContext ctx, final Object event) {}

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      LOG.log(
          System.Logger.Level.WARNING, "unhandled exception in pipeline, closing channel", cause);
      channel.close();
    }
  }
}
