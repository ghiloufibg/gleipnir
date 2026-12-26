package dev.gleipnir.examples.kv;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.Server;
import dev.gleipnir.core.channel.Transport;
import dev.gleipnir.core.channel.TransportConfig;
import dev.gleipnir.core.codec.LengthFieldFrameDecoder;
import dev.gleipnir.core.codec.LengthFieldFrameEncoder;
import dev.gleipnir.core.codec.LengthFieldType;
import java.net.SocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** A small binary key-value server: GET, PUT and DELETE over length-prefixed frames. */
public final class KeyValueServer {

  static final int MAX_FRAME = 1 << 20;

  private KeyValueServer() {}

  public static Server start(
      final Transport transport, final SocketAddress address, final TransportConfig config) {
    final Map<String, byte[]> store = new ConcurrentHashMap<>();
    return transport.bind(
        address,
        config,
        channel ->
            channel
                .pipeline()
                .addLast(new LengthFieldFrameDecoder(LengthFieldType.VARINT, MAX_FRAME))
                .addLast(new LengthFieldFrameEncoder(LengthFieldType.VARINT, MAX_FRAME))
                .addLast(KvCodecs.server())
                .addLast(new StoreHandler(store)));
  }

  private static final class StoreHandler implements ChannelHandler {
    private final Map<String, byte[]> store;

    StoreHandler(final Map<String, byte[]> store) {
      this.store = store;
    }

    @Override
    public void channelRead(final ChannelContext ctx, final Object msg) {
      final KvResponse response =
          switch ((KvRequest) msg) {
            case KvRequest.Get get -> {
              final byte[] value = store.get(get.key());
              yield value == null ? new KvResponse.NotFound() : new KvResponse.Value(value);
            }
            case KvRequest.Put put -> {
              store.put(put.key(), put.value());
              yield new KvResponse.Done();
            }
            case KvRequest.Delete delete ->
                store.remove(delete.key()) == null
                    ? new KvResponse.NotFound()
                    : new KvResponse.Done();
          };
      ctx.writeAndFlush(response);
    }

    @Override
    public void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
      if (cause instanceof GleipnirCodecException) {
        ctx.writeAndFlush(new KvResponse.Failure(cause.getMessage()));
        ctx.close();
      } else {
        ctx.fireExceptionCaught(cause);
      }
    }
  }
}
