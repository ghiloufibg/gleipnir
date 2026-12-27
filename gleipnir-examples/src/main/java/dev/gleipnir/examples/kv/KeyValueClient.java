package dev.gleipnir.examples.kv;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.GleipnirTimeoutException;
import dev.gleipnir.core.channel.Channel;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.codec.LengthFieldFrameDecoder;
import dev.gleipnir.core.codec.LengthFieldFrameEncoder;
import dev.gleipnir.core.codec.LengthFieldType;
import java.net.SocketAddress;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Blocking client for {@link KeyValueServer}; one request at a time. */
public final class KeyValueClient implements AutoCloseable {

  private static final long TIMEOUT_SECONDS = 10;

  private final Channel channel;
  private final BlockingQueue<KvResponse> responses;

  private KeyValueClient(final Channel channel, final BlockingQueue<KvResponse> responses) {
    this.channel = channel;
    this.responses = responses;
  }

  public static KeyValueClient connect(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    final BlockingQueue<KvResponse> responses = new LinkedBlockingQueue<>();
    final Channel channel =
        transport.connect(
            address,
            config,
            ch ->
                ch.pipeline()
                    .addLast(
                        new LengthFieldFrameDecoder(
                            LengthFieldType.VARINT, KeyValueServer.MAX_FRAME))
                    .addLast(
                        new LengthFieldFrameEncoder(
                            LengthFieldType.VARINT, KeyValueServer.MAX_FRAME))
                    .addLast(KvCodecs.client())
                    .addLast(
                        new ChannelHandler() {
                          @Override
                          public void channelRead(final ChannelContext ctx, final Object msg) {
                            responses.add((KvResponse) msg);
                          }
                        }));
    return new KeyValueClient(channel, responses);
  }

  public synchronized Optional<byte[]> get(final String key) {
    return switch (call(new KvRequest.Get(key))) {
      case KvResponse.Value value -> Optional.of(value.value());
      case KvResponse.NotFound notFound -> Optional.empty();
      default -> throw unexpected();
    };
  }

  public synchronized void put(final String key, final byte[] value) {
    if (!(call(new KvRequest.Put(key, value)) instanceof KvResponse.Done)) {
      throw unexpected();
    }
  }

  /** Returns true if the key existed. */
  public synchronized boolean delete(final String key) {
    return switch (call(new KvRequest.Delete(key))) {
      case KvResponse.Done done -> true;
      case KvResponse.NotFound notFound -> false;
      default -> throw unexpected();
    };
  }

  /** Sends an arbitrary frame payload, for protocol-violation tests. */
  public synchronized KvResponse call(final KvRequest request) {
    channel.writeAndFlush(request);
    try {
      final KvResponse response = responses.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      if (response == null) {
        throw new GleipnirTimeoutException("no response within " + TIMEOUT_SECONDS + "s");
      }
      return response;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GleipnirChannelException("interrupted", e);
    }
  }

  public Channel channel() {
    return channel;
  }

  @Override
  public void close() {
    channel.close();
  }

  private static GleipnirChannelException unexpected() {
    return new GleipnirChannelException("unexpected response");
  }
}
