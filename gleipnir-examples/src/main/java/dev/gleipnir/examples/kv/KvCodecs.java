package dev.gleipnir.examples.kv;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import java.nio.charset.StandardCharsets;

/**
 * Wire format of the key-value protocol, inside a varint length-prefixed frame.
 *
 * <p>Request: {@code op:1 keyLength:varint key value...} with op 1=GET, 2=PUT, 3=DELETE. Response:
 * {@code status:1 body...} with status 0=value, 1=not found, 2=done, 3=failure.
 */
public final class KvCodecs {

  private static final int OP_GET = 1;
  private static final int OP_PUT = 2;
  private static final int OP_DELETE = 3;
  private static final int ST_VALUE = 0;
  private static final int ST_NOT_FOUND = 1;
  private static final int ST_DONE = 2;
  private static final int ST_FAILURE = 3;

  private KvCodecs() {}

  /** Server side: decodes requests, encodes responses. */
  public static ChannelHandler server() {
    return new ChannelHandler() {
      @Override
      public void channelRead(final ChannelContext ctx, final Object msg) {
        if (msg instanceof Buffer frame) {
          ctx.fireChannelRead(decodeRequest(frame));
        } else {
          ctx.fireChannelRead(msg);
        }
      }

      @Override
      public void write(final ChannelContext ctx, final Object msg) {
        ctx.write(msg instanceof KvResponse response ? encode(ctx, response) : msg);
      }
    };
  }

  /** Client side: encodes requests, decodes responses. */
  public static ChannelHandler client() {
    return new ChannelHandler() {
      @Override
      public void channelRead(final ChannelContext ctx, final Object msg) {
        if (msg instanceof Buffer frame) {
          ctx.fireChannelRead(decodeResponse(frame));
        } else {
          ctx.fireChannelRead(msg);
        }
      }

      @Override
      public void write(final ChannelContext ctx, final Object msg) {
        ctx.write(msg instanceof KvRequest request ? encode(ctx, request) : msg);
      }
    };
  }

  static KvRequest decodeRequest(final Buffer frame) {
    try {
      final int op = frame.readUnsignedByte();
      final int keyLength = frame.readVarInt();
      final String key = frame.readString(keyLength, StandardCharsets.UTF_8);
      return switch (op) {
        case OP_GET -> new KvRequest.Get(key);
        case OP_PUT -> new KvRequest.Put(key, frame.readBytes(frame.readableBytes()));
        case OP_DELETE -> new KvRequest.Delete(key);
        default -> throw new GleipnirCodecException("unknown operation " + op);
      };
    } finally {
      frame.release();
    }
  }

  static KvResponse decodeResponse(final Buffer frame) {
    try {
      final int status = frame.readUnsignedByte();
      return switch (status) {
        case ST_VALUE -> new KvResponse.Value(frame.readBytes(frame.readableBytes()));
        case ST_NOT_FOUND -> new KvResponse.NotFound();
        case ST_DONE -> new KvResponse.Done();
        case ST_FAILURE ->
            new KvResponse.Failure(frame.readString(frame.readableBytes(), StandardCharsets.UTF_8));
        default -> throw new GleipnirCodecException("unknown status " + status);
      };
    } finally {
      frame.release();
    }
  }

  private static Buffer encode(final ChannelContext ctx, final KvRequest request) {
    return switch (request) {
      case KvRequest.Get get -> keyed(ctx, OP_GET, get.key(), new byte[0]);
      case KvRequest.Put put -> keyed(ctx, OP_PUT, put.key(), put.value());
      case KvRequest.Delete delete -> keyed(ctx, OP_DELETE, delete.key(), new byte[0]);
    };
  }

  private static Buffer encode(final ChannelContext ctx, final KvResponse response) {
    return switch (response) {
      case KvResponse.Value value -> status(ctx, ST_VALUE, value.value());
      case KvResponse.NotFound notFound -> status(ctx, ST_NOT_FOUND, new byte[0]);
      case KvResponse.Done done -> status(ctx, ST_DONE, new byte[0]);
      case KvResponse.Failure failure ->
          status(ctx, ST_FAILURE, failure.message().getBytes(StandardCharsets.UTF_8));
    };
  }

  private static Buffer keyed(
      final ChannelContext ctx, final int op, final String key, final byte[] value) {
    final byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
    final Buffer out = ctx.alloc().buffer(1 + 5 + keyBytes.length + value.length);
    out.writeByte(op).writeVarInt(keyBytes.length).writeBytes(keyBytes).writeBytes(value);
    return out;
  }

  private static Buffer status(final ChannelContext ctx, final int status, final byte[] body) {
    final Buffer out = ctx.alloc().buffer(1 + body.length);
    out.writeByte(status).writeBytes(body);
    return out;
  }
}
