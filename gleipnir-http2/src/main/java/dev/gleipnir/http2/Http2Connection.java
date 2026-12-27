package dev.gleipnir.http2;

import dev.gleipnir.core.channel.ChannelContext;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.channel.ShutdownEvent;
import dev.gleipnir.http.HttpHandler;
import dev.gleipnir.http.HttpHeaders;
import dev.gleipnir.http.HttpHeaders.Header;
import dev.gleipnir.http.HttpLimits;
import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The server side of one HTTP/2 connection (RFC 9113): stream state, flow control, header blocks
 * and the translation of complete requests into {@link HttpHandler} calls.
 *
 * <p>A request is passed to the handler when it has been received completely, on a new virtual
 * thread, so a slow handler does not hold up other streams. The response is written as HEADERS and
 * DATA frames within the flow-control windows of the peer. A {@link PushPolicy} may add promised
 * streams, and a connection that began as an HTTP/1.1 {@code Upgrade: h2c} request answers that
 * request on stream 1.
 */
final class Http2Connection implements ChannelHandler {

  private static final System.Logger LOG = System.getLogger(Http2Connection.class.getName());

  private static final int DEFAULT_WINDOW = 65_535;
  private static final int DEFAULT_MAX_FRAME_SIZE = 16_384;
  private static final long MAX_WINDOW = 0x7FFFFFFFL;
  private static final int MAX_CONCURRENT_STREAMS = 100;
  private static final Set<String> UPGRADE_ONLY =
      Set.of("connection", "upgrade", "http2-settings", "keep-alive", "proxy-connection");
  private static final Set<String> CONNECTION_SPECIFIC =
      Set.of("connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade");

  private static final int SETTINGS_HEADER_TABLE_SIZE = 0x1;
  private static final int SETTINGS_ENABLE_PUSH = 0x2;
  private static final int SETTINGS_MAX_CONCURRENT_STREAMS = 0x3;
  private static final int SETTINGS_INITIAL_WINDOW_SIZE = 0x4;
  private static final int SETTINGS_MAX_FRAME_SIZE = 0x5;
  private static final int SETTINGS_MAX_HEADER_LIST_SIZE = 0x6;

  /** The HTTP/1.1 request that switched the connection to HTTP/2, and its decoded settings. */
  record Upgrade(HttpRequest request, byte[] settings) {}

  private record Pushed(HttpRequest request, HttpResponse response) {}

  private enum State {
    OPEN,
    HALF_CLOSED_REMOTE
  }

  private static final class Stream {
    final int id;
    State state;
    long sendWindow;
    long recvWindow = DEFAULT_WINDOW;
    String method;
    String path;
    String authority;
    String scheme = "https";
    List<Header> headers = List.of();
    final ByteArrayOutputStream body = new ByteArrayOutputStream();
    long contentLength = -1;
    long received;
    byte[] pending;
    int pendingOffset;
    boolean headersSeen;
    boolean handling;

    Stream(final int id, final long sendWindow) {
      this.id = id;
      this.sendWindow = sendWindow;
    }

    boolean hasPending() {
      return pending != null && pendingOffset < pending.length;
    }
  }

  private final HttpHandler handler;
  private final HttpLimits limits;
  private final PushPolicy pushPolicy;
  private final Upgrade upgrade;
  private final HpackDecoder hpackDecoder;
  private final HpackEncoder hpackEncoder = new HpackEncoder();
  private final Map<Integer, Stream> streams = new LinkedHashMap<>();

  private int lastStreamId;
  private int nextPushId = 2;
  private volatile boolean pushEnabled = true;
  private int remoteMaxFrameSize = DEFAULT_MAX_FRAME_SIZE;
  private long remoteInitialWindow = DEFAULT_WINDOW;
  private long connectionSendWindow = DEFAULT_WINDOW;
  private long connectionRecvWindow = DEFAULT_WINDOW;
  private boolean goAwaySent;

  private int blockStream;
  private boolean blockEndStream;
  private boolean blockInvalid;
  private boolean blockRefused;
  private final ByteArrayOutputStream block = new ByteArrayOutputStream();

  Http2Connection(
      final HttpHandler handler,
      final HttpLimits limits,
      final PushPolicy pushPolicy,
      final Upgrade upgrade) {
    this.handler = handler;
    this.limits = limits;
    this.pushPolicy = pushPolicy;
    this.upgrade = upgrade;
    this.hpackDecoder = new HpackDecoder(4096, limits.maxHeaderBytes());
  }

  @Override
  public void handlerAdded(final ChannelContext ctx) {
    final ByteBuffer settings = ByteBuffer.allocate(12);
    settings.putShort((short) SETTINGS_MAX_CONCURRENT_STREAMS).putInt(MAX_CONCURRENT_STREAMS);
    settings.putShort((short) SETTINGS_MAX_HEADER_LIST_SIZE).putInt(limits.maxHeaderBytes());
    send(ctx, Http2Frame.SETTINGS, 0, 0, settings.array());
    ctx.flush();
    if (upgrade != null) {
      startUpgraded(ctx);
    }
  }

  /** The request of an h2c upgrade becomes stream 1, already half-closed on the client side. */
  private synchronized void startUpgraded(final ChannelContext ctx) {
    try {
      applySettings(upgrade.settings());
      final HttpRequest request = upgrade.request();
      final Stream stream = new Stream(1, remoteInitialWindow);
      stream.state = State.HALF_CLOSED_REMOTE;
      stream.method = request.method();
      stream.path = request.target();
      stream.authority = request.headers().get("Host");
      stream.scheme = "http";
      final List<Header> regular = new ArrayList<>();
      for (final Header header : request.headers().entries()) {
        final String name = header.name().toLowerCase(Locale.ROOT);
        if (!UPGRADE_ONLY.contains(name) && !name.equals("transfer-encoding")) {
          regular.add(new Header(name, header.value()));
        }
      }
      stream.headers = regular;
      stream.headersSeen = true;
      stream.body.writeBytes(request.body());
      stream.received = request.body().length;
      lastStreamId = 1;
      streams.put(1, stream);
      finishRequest(ctx, stream);
    } catch (final Http2Exception e) {
      fail(ctx, e);
    } finally {
      ctx.flush();
    }
  }

  @Override
  public synchronized void channelRead(final ChannelContext ctx, final Object msg) {
    if (!(msg instanceof Http2Frame frame)) {
      ctx.fireChannelRead(msg);
      return;
    }
    if (goAwaySent) {
      return;
    }
    try {
      handle(ctx, frame);
    } catch (final Http2Exception e) {
      fail(ctx, e);
    } finally {
      ctx.flush();
    }
  }

  @Override
  public synchronized void exceptionCaught(final ChannelContext ctx, final Throwable cause) {
    if (cause instanceof Http2Exception e) {
      fail(ctx, e);
      ctx.flush();
    } else {
      ctx.fireExceptionCaught(cause);
    }
  }

  @Override
  public synchronized void userEventTriggered(final ChannelContext ctx, final Object event) {
    if (event == ShutdownEvent.INSTANCE) {
      goAway(ctx, Http2Exception.NO_ERROR, "shutting down");
      ctx.flush();
      ctx.close();
    } else {
      ctx.fireUserEventTriggered(event);
    }
  }

  @Override
  public synchronized void channelInactive(final ChannelContext ctx) {
    streams.clear();
    ctx.fireChannelInactive();
  }

  private void fail(final ChannelContext ctx, final Http2Exception e) {
    if (e.isStreamError()) {
      resetStream(ctx, e.streamId(), e.errorCode());
    } else {
      LOG.log(System.Logger.Level.DEBUG, "connection error: " + e.getMessage());
      goAway(ctx, e.errorCode(), e.getMessage());
      ctx.flush();
      ctx.close();
    }
  }

  private void handle(final ChannelContext ctx, final Http2Frame frame) {
    if (blockStream != 0
        && (frame.type() != Http2Frame.CONTINUATION || frame.streamId() != blockStream)) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "frame inside a header block");
    }
    switch (frame.type()) {
      case Http2Frame.DATA -> handleData(ctx, frame);
      case Http2Frame.HEADERS -> handleHeaders(ctx, frame);
      case Http2Frame.PRIORITY -> handlePriority(frame);
      case Http2Frame.RST_STREAM -> handleResetStream(frame);
      case Http2Frame.SETTINGS -> handleSettings(ctx, frame);
      case Http2Frame.PUSH_PROMISE ->
          throw connectionError(Http2Exception.PROTOCOL_ERROR, "PUSH_PROMISE from a client");
      case Http2Frame.PING -> handlePing(ctx, frame);
      case Http2Frame.GOAWAY -> handleGoAway(ctx, frame);
      case Http2Frame.WINDOW_UPDATE -> handleWindowUpdate(ctx, frame);
      case Http2Frame.CONTINUATION -> handleContinuation(ctx, frame);
      default -> {
        // Unknown frame types are ignored (RFC 9113 section 4.1).
      }
    }
  }

  // ---- DATA ----------------------------------------------------------------------------------

  private void handleData(final ChannelContext ctx, final Http2Frame frame) {
    final int id = requireStream(frame);
    final byte[] payload = frame.payload();
    int from = 0;
    int to = payload.length;
    if (frame.has(Http2Frame.FLAG_PADDED)) {
      if (payload.length == 0) {
        throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "padded DATA without length");
      }
      final int padding = payload[0] & 0xFF;
      if (padding >= payload.length) {
        throw connectionError(Http2Exception.PROTOCOL_ERROR, "padding exceeds the payload");
      }
      from = 1;
      to = payload.length - padding;
    }
    final Stream stream = streams.get(id);
    if (stream == null && isIdle(id)) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "DATA on an idle stream");
    }
    connectionRecvWindow -= payload.length;
    if (connectionRecvWindow < 0) {
      throw connectionError(Http2Exception.FLOW_CONTROL_ERROR, "connection window exceeded");
    }
    if (payload.length > 0) {
      sendWindowUpdate(ctx, 0, payload.length);
      connectionRecvWindow += payload.length;
    }
    if (stream == null || stream.state != State.OPEN) {
      throw Http2Exception.streamError(id, Http2Exception.STREAM_CLOSED, "DATA on a closed stream");
    }
    stream.recvWindow -= payload.length;
    if (stream.recvWindow < 0) {
      throw Http2Exception.streamError(
          id, Http2Exception.FLOW_CONTROL_ERROR, "stream window exceeded");
    }
    stream.received += to - from;
    if (stream.received > limits.maxBodyBytes()) {
      throw Http2Exception.streamError(
          id, Http2Exception.ENHANCE_YOUR_CALM, "request body over the limit");
    }
    stream.body.write(payload, from, to - from);
    final boolean end = frame.has(Http2Frame.FLAG_END_STREAM);
    if (payload.length > 0 && !end) {
      sendWindowUpdate(ctx, id, payload.length);
      stream.recvWindow += payload.length;
    }
    if (end) {
      finishRequest(ctx, stream);
    }
  }

  // ---- HEADERS and CONTINUATION --------------------------------------------------------------

  private void handleHeaders(final ChannelContext ctx, final Http2Frame frame) {
    final int id = requireStream(frame);
    final byte[] payload = frame.payload();
    int from = 0;
    int to = payload.length;
    if (frame.has(Http2Frame.FLAG_PADDED)) {
      if (payload.length == 0) {
        throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "padded HEADERS without length");
      }
      from = 1;
      to = payload.length - (payload[0] & 0xFF);
      if (to < from) {
        throw connectionError(Http2Exception.PROTOCOL_ERROR, "padding exceeds the payload");
      }
    }
    boolean selfDependency = false;
    if (frame.has(Http2Frame.FLAG_PRIORITY)) {
      if (to - from < 5) {
        throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "HEADERS priority too short");
      }
      final int dependency = ByteBuffer.wrap(payload, from, 4).getInt() & 0x7FFFFFFF;
      selfDependency = dependency == id;
      from += 5;
    }
    final Stream existing = streams.get(id);
    blockInvalid = selfDependency;
    blockRefused = false;
    if (existing == null) {
      if ((id & 1) == 0 || id <= lastStreamId) {
        throw connectionError(
            id <= lastStreamId ? Http2Exception.STREAM_CLOSED : Http2Exception.PROTOCOL_ERROR,
            "HEADERS on stream " + id);
      }
      lastStreamId = id;
      blockRefused = streams.size() >= MAX_CONCURRENT_STREAMS;
    } else if (existing.state != State.OPEN) {
      throw Http2Exception.streamError(id, Http2Exception.STREAM_CLOSED, "HEADERS after the end");
    } else if (!frame.has(Http2Frame.FLAG_END_STREAM)) {
      throw Http2Exception.streamError(
          id, Http2Exception.PROTOCOL_ERROR, "trailers without END_STREAM");
    }
    block.reset();
    block.write(payload, from, to - from);
    blockStream = id;
    blockEndStream = frame.has(Http2Frame.FLAG_END_STREAM);
    if (frame.has(Http2Frame.FLAG_END_HEADERS)) {
      completeBlock(ctx);
    }
  }

  private void handleContinuation(final ChannelContext ctx, final Http2Frame frame) {
    if (blockStream == 0) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "CONTINUATION without HEADERS");
    }
    block.writeBytes(frame.payload());
    if (block.size() > 4L * limits.maxHeaderBytes()) {
      throw connectionError(Http2Exception.ENHANCE_YOUR_CALM, "header block too large");
    }
    if (frame.has(Http2Frame.FLAG_END_HEADERS)) {
      completeBlock(ctx);
    }
  }

  private void completeBlock(final ChannelContext ctx) {
    final int id = blockStream;
    final boolean endStream = blockEndStream;
    blockStream = 0;
    final List<Header> headers = hpackDecoder.decode(block.toByteArray());
    block.reset();
    if (blockInvalid) {
      throw Http2Exception.streamError(id, Http2Exception.PROTOCOL_ERROR, "invalid HEADERS");
    }
    long listSize = 0;
    for (final Header header : headers) {
      listSize += header.name().length() + header.value().length() + 32L;
    }
    if (listSize > limits.maxHeaderBytes() || headers.size() > limits.maxHeaderCount()) {
      throw Http2Exception.streamError(
          id, Http2Exception.ENHANCE_YOUR_CALM, "header list over the limit");
    }
    final Stream existing = streams.get(id);
    if (existing == null) {
      if (blockRefused) {
        throw Http2Exception.streamError(id, Http2Exception.REFUSED_STREAM, "too many streams");
      }
      final Stream stream = new Stream(id, remoteInitialWindow);
      stream.state = endStream ? State.HALF_CLOSED_REMOTE : State.OPEN;
      streams.put(id, stream);
      readRequestHeaders(stream, headers);
      if (endStream) {
        finishRequest(ctx, stream);
      }
    } else {
      readTrailers(existing, headers);
      finishRequest(ctx, existing);
    }
  }

  private void readRequestHeaders(final Stream stream, final List<Header> headers) {
    final List<Header> regular = new ArrayList<>();
    final Set<String> pseudoSeen = new HashSet<>();
    final List<String> cookies = new ArrayList<>();
    boolean regularSeen = false;
    for (final Header header : headers) {
      final String name = header.name();
      final String value = header.value();
      checkFieldSyntax(stream, name, value);
      if (name.startsWith(":")) {
        if (regularSeen || !pseudoSeen.add(name)) {
          throw malformed(stream, "misplaced or repeated pseudo-header " + name);
        }
        switch (name) {
          case ":method" -> stream.method = value;
          case ":path" -> stream.path = value;
          case ":authority" -> stream.authority = value;
          case ":scheme" -> stream.scheme = value;
          default -> throw malformed(stream, "unknown pseudo-header " + name);
        }
        continue;
      }
      regularSeen = true;
      if (CONNECTION_SPECIFIC.contains(name)) {
        throw malformed(stream, "connection-specific header " + name);
      }
      if (name.equals("te") && !value.equalsIgnoreCase("trailers")) {
        throw malformed(stream, "te other than trailers");
      }
      if (name.equals("cookie")) {
        cookies.add(value);
      } else {
        regular.add(header);
      }
      if (name.equals("content-length")) {
        final long length = parseLength(stream, value);
        if (stream.contentLength >= 0 && stream.contentLength != length) {
          throw malformed(stream, "conflicting content-length");
        }
        stream.contentLength = length;
      }
    }
    if (stream.method == null
        || !pseudoSeen.contains(":scheme")
        || stream.path == null
        || stream.path.isEmpty()
        || stream.method.equals("CONNECT")) {
      throw malformed(stream, "missing :method, :scheme or :path");
    }
    if (!cookies.isEmpty()) {
      regular.add(new Header("cookie", String.join("; ", cookies)));
    }
    if (stream.authority != null && regular.stream().noneMatch(h -> h.name().equals("host"))) {
      regular.add(new Header("host", stream.authority));
    }
    stream.headers = regular;
    stream.headersSeen = true;
  }

  private void readTrailers(final Stream stream, final List<Header> headers) {
    for (final Header header : headers) {
      checkFieldSyntax(stream, header.name(), header.value());
      if (header.name().startsWith(":")) {
        throw malformed(stream, "pseudo-header in trailers");
      }
    }
  }

  private static void checkFieldSyntax(final Stream stream, final String name, final String value) {
    if (name.isEmpty() || (name.length() == 1 && name.charAt(0) == ':')) {
      throw malformed(stream, "empty header name");
    }
    for (int i = 0; i < name.length(); i++) {
      final char c = name.charAt(i);
      if ((c >= 'A' && c <= 'Z') || c <= ' ' || c == 0x7F) {
        throw malformed(stream, "invalid character in header name");
      }
    }
    for (int i = 0; i < value.length(); i++) {
      final char c = value.charAt(i);
      if (c == 0 || c == '\r' || c == '\n') {
        throw malformed(stream, "invalid character in header value");
      }
    }
  }

  private static long parseLength(final Stream stream, final String value) {
    try {
      final long length = Long.parseLong(value.trim());
      if (length < 0) {
        throw malformed(stream, "negative content-length");
      }
      return length;
    } catch (final NumberFormatException e) {
      throw malformed(stream, "invalid content-length");
    }
  }

  private static Http2Exception malformed(final Stream stream, final String message) {
    return Http2Exception.streamError(stream.id, Http2Exception.PROTOCOL_ERROR, message);
  }

  // ---- request completion and response -------------------------------------------------------

  private void finishRequest(final ChannelContext ctx, final Stream stream) {
    stream.state = State.HALF_CLOSED_REMOTE;
    if (stream.contentLength >= 0 && stream.contentLength != stream.received) {
      throw malformed(stream, "content-length does not match the body");
    }
    final HttpRequest request =
        new HttpRequest(
            stream.method,
            stream.path,
            "HTTP/2.0",
            new HttpHeaders(stream.headers),
            stream.body.toByteArray());
    // The handler may block, so it runs on its own virtual thread and does not hold up the other
    // streams. The response goes back through the channel executor and the connection lock.
    stream.handling = true;
    Thread.ofVirtual()
        .name("gleipnir-h2-stream-" + stream.id)
        .start(
            () -> {
              HttpResponse response;
              try {
                response = handler.handle(request);
              } catch (final RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "handler failed for " + request, e);
                response = HttpResponse.text(500, "internal server error");
              }
              final HttpResponse result = response;
              final List<Pushed> pushes = collectPushes(stream, request, result);
              ctx.channel()
                  .executor()
                  .execute(
                      () -> deliver(ctx, stream, result, request.method().equals("HEAD"), pushes));
            });
  }

  private synchronized void deliver(
      final ChannelContext ctx,
      final Stream stream,
      final HttpResponse response,
      final boolean headOnly,
      final List<Pushed> pushes) {
    stream.handling = false;
    if (goAwaySent || !ctx.channel().isActive() || streams.get(stream.id) != stream) {
      return;
    }
    try {
      final List<Stream> promised = promise(ctx, stream, pushes);
      sendResponse(ctx, stream, response, headOnly);
      for (int i = 0; i < promised.size(); i++) {
        sendResponse(ctx, promised.get(i), pushes.get(i).response(), false);
      }
    } catch (final Http2Exception e) {
      fail(ctx, e);
    } finally {
      ctx.flush();
    }
  }

  private void sendResponse(
      final ChannelContext ctx,
      final Stream stream,
      final HttpResponse response,
      final boolean headOnly) {
    final List<Header> fields = new ArrayList<>();
    fields.add(new Header(":status", Integer.toString(response.status())));
    boolean hasLength = false;
    for (final Header header : response.headers().entries()) {
      final String name = header.name().toLowerCase(Locale.ROOT);
      if (CONNECTION_SPECIFIC.contains(name)) {
        continue;
      }
      hasLength |= name.equals("content-length");
      fields.add(new Header(name, header.value()));
    }
    final byte[] body = response.body();
    if (!hasLength) {
      fields.add(new Header("content-length", Integer.toString(body.length)));
    }
    final boolean noBody = headOnly || body.length == 0;
    writeHeaderBlock(ctx, stream.id, hpackEncoder.encode(fields), noBody);
    if (noBody) {
      streams.remove(stream.id);
      return;
    }
    stream.pending = body;
    stream.pendingOffset = 0;
    pump(ctx, stream);
  }

  /** Runs the push policy and the handler for each resource; called off the connection thread. */
  private List<Pushed> collectPushes(
      final Stream stream, final HttpRequest request, final HttpResponse response) {
    if (pushPolicy == null || !pushEnabled || !request.method().equals("GET")) {
      return List.of();
    }
    final String authority =
        stream.authority != null ? stream.authority : request.headers().get("Host");
    if (authority == null) {
      return List.of();
    }
    final List<Pushed> pushed = new ArrayList<>();
    try {
      for (final String path : pushPolicy.pushesFor(request, response)) {
        if (pushed.size() == PushPolicy.MAX_PUSHES) {
          break;
        }
        if (!path.startsWith("/")) {
          continue;
        }
        final HttpRequest promisedRequest =
            new HttpRequest(
                "GET",
                path,
                "HTTP/2.0",
                new HttpHeaders(List.of(new Header("host", authority))),
                new byte[0]);
        pushed.add(new Pushed(promisedRequest, handler.handle(promisedRequest)));
      }
    } catch (final RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "push failed for " + request, e);
    }
    return pushed;
  }

  /** Sends a PUSH_PROMISE on the parent stream for each push and opens the promised streams. */
  private List<Stream> promise(
      final ChannelContext ctx, final Stream parent, final List<Pushed> pushes) {
    final List<Stream> promised = new ArrayList<>();
    for (final Pushed push : pushes) {
      final Stream stream = new Stream(nextPushId, remoteInitialWindow);
      nextPushId += 2;
      stream.state = State.HALF_CLOSED_REMOTE;
      streams.put(stream.id, stream);
      promised.add(stream);
      final List<Header> fields = new ArrayList<>();
      fields.add(new Header(":method", "GET"));
      fields.add(new Header(":scheme", parent.scheme));
      fields.add(new Header(":authority", push.request().headers().get("host")));
      fields.add(new Header(":path", push.request().target()));
      writePushPromise(ctx, parent.id, stream.id, hpackEncoder.encode(fields));
    }
    return promised;
  }

  private void writePushPromise(
      final ChannelContext ctx, final int parentId, final int promisedId, final byte[] encoded) {
    int offset = 0;
    boolean first = true;
    do {
      final int room = first ? remoteMaxFrameSize - 4 : remoteMaxFrameSize;
      final int length = Math.min(room, encoded.length - offset);
      final boolean last = offset + length >= encoded.length;
      final ByteBuffer payload = ByteBuffer.allocate((first ? 4 : 0) + length);
      if (first) {
        payload.putInt(promisedId);
      }
      payload.put(encoded, offset, length);
      send(
          ctx,
          first ? Http2Frame.PUSH_PROMISE : Http2Frame.CONTINUATION,
          last ? Http2Frame.FLAG_END_HEADERS : 0,
          parentId,
          payload.array());
      offset += length;
      first = false;
    } while (offset < encoded.length);
  }

  private boolean isIdle(final int id) {
    return (id & 1) == 1 ? id > lastStreamId : id >= nextPushId;
  }

  private void writeHeaderBlock(
      final ChannelContext ctx, final int id, final byte[] encoded, final boolean endStream) {
    int offset = 0;
    boolean first = true;
    do {
      final int length = Math.min(remoteMaxFrameSize, encoded.length - offset);
      final boolean last = offset + length >= encoded.length;
      int flags = last ? Http2Frame.FLAG_END_HEADERS : 0;
      if (first && endStream) {
        flags |= Http2Frame.FLAG_END_STREAM;
      }
      send(
          ctx,
          first ? Http2Frame.HEADERS : Http2Frame.CONTINUATION,
          flags,
          id,
          java.util.Arrays.copyOfRange(encoded, offset, offset + length));
      offset += length;
      first = false;
    } while (offset < encoded.length);
  }

  /** Writes as much of the pending response body as the flow-control windows allow. */
  private void pump(final ChannelContext ctx, final Stream stream) {
    while (stream.hasPending()) {
      final long allowed = Math.min(stream.sendWindow, connectionSendWindow);
      final int length =
          (int)
              Math.min(
                  Math.min(allowed, remoteMaxFrameSize),
                  stream.pending.length - stream.pendingOffset);
      if (length <= 0) {
        return;
      }
      final boolean last = stream.pendingOffset + length == stream.pending.length;
      send(
          ctx,
          Http2Frame.DATA,
          last ? Http2Frame.FLAG_END_STREAM : 0,
          stream.id,
          java.util.Arrays.copyOfRange(
              stream.pending, stream.pendingOffset, stream.pendingOffset + length));
      stream.pendingOffset += length;
      stream.sendWindow -= length;
      connectionSendWindow -= length;
      if (last) {
        stream.pending = null;
        streams.remove(stream.id);
      }
    }
  }

  private void pumpAll(final ChannelContext ctx) {
    for (final Stream stream : new ArrayList<>(streams.values())) {
      if (stream.hasPending()) {
        pump(ctx, stream);
      }
    }
  }

  // ---- other frames --------------------------------------------------------------------------

  private void handlePriority(final Http2Frame frame) {
    final int id = requireStream(frame);
    if (frame.payload().length != 5) {
      throw Http2Exception.streamError(id, Http2Exception.FRAME_SIZE_ERROR, "PRIORITY length");
    }
    final int dependency = ByteBuffer.wrap(frame.payload()).getInt() & 0x7FFFFFFF;
    if (dependency == id) {
      throw Http2Exception.streamError(id, Http2Exception.PROTOCOL_ERROR, "self dependency");
    }
  }

  private void handleResetStream(final Http2Frame frame) {
    final int id = requireStream(frame);
    if (frame.payload().length != 4) {
      throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "RST_STREAM length");
    }
    if (!streams.containsKey(id) && isIdle(id)) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "RST_STREAM on an idle stream");
    }
    streams.remove(id);
  }

  private void handleSettings(final ChannelContext ctx, final Http2Frame frame) {
    if (frame.streamId() != 0) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "SETTINGS on a stream");
    }
    final byte[] payload = frame.payload();
    if (frame.has(Http2Frame.FLAG_ACK)) {
      if (payload.length != 0) {
        throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "SETTINGS acknowledgement payload");
      }
      return;
    }
    applySettings(payload);
    send(ctx, Http2Frame.SETTINGS, Http2Frame.FLAG_ACK, 0, new byte[0]);
    pumpAll(ctx);
  }

  private void applySettings(final byte[] payload) {
    if (payload.length % 6 != 0) {
      throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "SETTINGS length");
    }
    final ByteBuffer in = ByteBuffer.wrap(payload);
    while (in.hasRemaining()) {
      final int id = in.getShort() & 0xFFFF;
      final long value = in.getInt() & 0xFFFFFFFFL;
      switch (id) {
        case SETTINGS_ENABLE_PUSH -> {
          if (value > 1) {
            throw connectionError(Http2Exception.PROTOCOL_ERROR, "ENABLE_PUSH out of range");
          }
          pushEnabled = value == 1;
        }
        case SETTINGS_INITIAL_WINDOW_SIZE -> {
          if (value > MAX_WINDOW) {
            throw connectionError(Http2Exception.FLOW_CONTROL_ERROR, "initial window too large");
          }
          final long delta = value - remoteInitialWindow;
          remoteInitialWindow = value;
          for (final Stream stream : streams.values()) {
            stream.sendWindow += delta;
            if (stream.sendWindow > MAX_WINDOW) {
              throw connectionError(Http2Exception.FLOW_CONTROL_ERROR, "stream window overflow");
            }
          }
        }
        case SETTINGS_MAX_FRAME_SIZE -> {
          if (value < DEFAULT_MAX_FRAME_SIZE || value > 0xFFFFFF) {
            throw connectionError(Http2Exception.PROTOCOL_ERROR, "MAX_FRAME_SIZE out of range");
          }
          remoteMaxFrameSize = (int) value;
        }
        case SETTINGS_HEADER_TABLE_SIZE,
            SETTINGS_MAX_CONCURRENT_STREAMS,
            SETTINGS_MAX_HEADER_LIST_SIZE -> {}
        default -> {
          // Unknown settings are ignored (RFC 9113 section 6.5.2).
        }
      }
    }
  }

  private void handlePing(final ChannelContext ctx, final Http2Frame frame) {
    if (frame.streamId() != 0) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "PING on a stream");
    }
    if (frame.payload().length != 8) {
      throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "PING length");
    }
    if (!frame.has(Http2Frame.FLAG_ACK)) {
      send(ctx, Http2Frame.PING, Http2Frame.FLAG_ACK, 0, frame.payload());
    }
  }

  private void handleGoAway(final ChannelContext ctx, final Http2Frame frame) {
    if (frame.streamId() != 0) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "GOAWAY on a stream");
    }
    if (frame.payload().length < 8) {
      throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "GOAWAY length");
    }
    ctx.flush();
    ctx.close();
  }

  private void handleWindowUpdate(final ChannelContext ctx, final Http2Frame frame) {
    if (frame.payload().length != 4) {
      throw connectionError(Http2Exception.FRAME_SIZE_ERROR, "WINDOW_UPDATE length");
    }
    final int id = frame.streamId();
    final long increment = ByteBuffer.wrap(frame.payload()).getInt() & 0x7FFFFFFFL;
    if (id == 0) {
      if (increment == 0) {
        throw connectionError(Http2Exception.PROTOCOL_ERROR, "zero window increment");
      }
      connectionSendWindow += increment;
      if (connectionSendWindow > MAX_WINDOW) {
        throw connectionError(Http2Exception.FLOW_CONTROL_ERROR, "connection window overflow");
      }
    } else {
      final Stream stream = streams.get(id);
      if (stream == null) {
        if (isIdle(id)) {
          throw connectionError(Http2Exception.PROTOCOL_ERROR, "WINDOW_UPDATE on an idle stream");
        }
        return;
      }
      if (increment == 0) {
        throw Http2Exception.streamError(id, Http2Exception.PROTOCOL_ERROR, "zero increment");
      }
      stream.sendWindow += increment;
      if (stream.sendWindow > MAX_WINDOW) {
        throw Http2Exception.streamError(
            id, Http2Exception.FLOW_CONTROL_ERROR, "stream window overflow");
      }
    }
    pumpAll(ctx);
  }

  // ---- helpers -------------------------------------------------------------------------------

  private static int requireStream(final Http2Frame frame) {
    if (frame.streamId() == 0) {
      throw connectionError(Http2Exception.PROTOCOL_ERROR, "frame type needs a stream");
    }
    return frame.streamId();
  }

  private static Http2Exception connectionError(final int code, final String message) {
    return Http2Exception.connectionError(code, message);
  }

  private void send(
      final ChannelContext ctx,
      final int type,
      final int flags,
      final int streamId,
      final byte[] payload) {
    if (!ctx.channel().isActive()) {
      return;
    }
    ctx.write(new Http2Frame(type, flags, streamId, payload));
  }

  private void sendWindowUpdate(final ChannelContext ctx, final int streamId, final int increment) {
    send(
        ctx,
        Http2Frame.WINDOW_UPDATE,
        0,
        streamId,
        ByteBuffer.allocate(4).putInt(increment).array());
  }

  private void resetStream(final ChannelContext ctx, final int streamId, final int code) {
    streams.remove(streamId);
    send(ctx, Http2Frame.RST_STREAM, 0, streamId, ByteBuffer.allocate(4).putInt(code).array());
  }

  private void goAway(final ChannelContext ctx, final int code, final String debug) {
    if (goAwaySent) {
      return;
    }
    goAwaySent = true;
    final byte[] text = debug.getBytes(StandardCharsets.UTF_8);
    final ByteBuffer payload = ByteBuffer.allocate(8 + text.length);
    payload.putInt(lastStreamId).putInt(code).put(text);
    send(ctx, Http2Frame.GOAWAY, 0, 0, payload.array());
  }
}
