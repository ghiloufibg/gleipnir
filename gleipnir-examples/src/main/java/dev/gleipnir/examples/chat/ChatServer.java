package dev.gleipnir.examples.chat;

import dev.gleipnir.core.channel.AttributeKey;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.codec.DelimiterFrameDecoder;
import dev.gleipnir.core.codec.StringDecoder;
import dev.gleipnir.core.codec.StringEncoder;
import java.net.SocketAddress;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Line-based chat. A line is broadcast to everyone else as {@code name: text}. {@code /nick NAME}
 * renames, {@code /quit} leaves.
 */
public final class ChatServer {

  private static final int MAX_LINE = 1024;
  private static final AttributeKey<String> NAME = AttributeKey.of("chat.name");

  private ChatServer() {}

  public static Server start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    final Set<Channel> members = ConcurrentHashMap.newKeySet();
    final AtomicInteger counter = new AtomicInteger();
    return transport.bind(
        address,
        config,
        channel ->
            channel
                .pipeline()
                .addLast(DelimiterFrameDecoder.lines(MAX_LINE))
                .addLast(new StringDecoder())
                .addLast(new StringEncoder())
                .addLast(new ChatHandler(members, counter)));
  }

  private static final class ChatHandler implements ChannelHandler {
    private final Set<Channel> members;
    private final AtomicInteger counter;

    ChatHandler(final Set<Channel> members, final AtomicInteger counter) {
      this.members = members;
      this.counter = counter;
    }

    @Override
    public void channelActive(final ChannelContext ctx) {
      final String name = "user-" + counter.incrementAndGet();
      ctx.channel().attr(NAME, name);
      ctx.writeAndFlush("Welcome, you are " + name + "\n");
      broadcast(ctx.channel(), "* " + name + " joined\n");
      members.add(ctx.channel());
      ctx.fireChannelActive();
    }

    @Override
    public void channelInactive(final ChannelContext ctx) {
      if (members.remove(ctx.channel())) {
        broadcast(ctx.channel(), "* " + ctx.channel().attr(NAME) + " left\n");
      }
      ctx.fireChannelInactive();
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      final String line = (String) msg;
      if (line.equals("/quit")) {
        ctx.close();
      } else if (line.startsWith("/nick ")) {
        final String old = ctx.channel().attr(NAME);
        final String name = line.substring(6).trim();
        ctx.channel().attr(NAME, name);
        broadcast(ctx.channel(), "* " + old + " is now " + name + "\n");
        ctx.writeAndFlush("You are now " + name + "\n");
      } else {
        broadcast(ctx.channel(), ctx.channel().attr(NAME) + ": " + line + "\n");
      }
    }

    @Override
    public void userEventTriggered(final ChannelContext ctx, final Object event) {
      if (event == ShutdownEvent.INSTANCE) {
        ctx.writeAndFlush("* server shutting down\n");
        ctx.close();
      } else {
        ctx.fireUserEventTriggered(event);
      }
    }

    private void broadcast(final Channel sender, final String text) {
      for (final Channel member : members) {
        if (member != sender && member.isActive()) {
          try {
            member.writeAndFlush(text);
          } catch (final RuntimeException ignored) {
            // the member disconnected while we were writing; its own channelInactive cleans up
          }
        }
      }
    }
  }
}
