# Gleipnir

A small networking framework for the JVM, for services and tools that need a TCP server, a custom
binary protocol, HTTP/1.1 or WebSocket without pulling in a large framework. Java 25, zero runtime
dependencies, a Netty-style handler API, and a choice of two I/O models behind the same code.

Gleipnir is not a Netty replacement. Netty is battle-tested, fast, and covers dozens of protocols.
Gleipnir aims at the many projects for which Netty's size and complexity are more than the job
needs.

| | Netty | Gleipnir |
|---|---|---|
| Size | many modules | one core plus optional transports and protocols |
| Dependencies | several, optional native libraries | none, JDK only |
| Default I/O model | event loops | virtual threads (blocking code), event loop optional |
| Handler code | asynchronous, reference counting, futures | plain blocking style by default, reference counting opt-in |
| Stack traces | asynchronous | normal ones on the default transport |

## Getting started

Gleipnir is not published to a Maven repository. Clone it, install it into your local repository,
and depend on the modules you need (all share the group id and version of the root `pom.xml`):

```
git clone https://github.com/ghiloufibg/gleipnir.git
cd gleipnir
mvn install -DskipTests
```

Run an example server (the HTTP file server serves a directory; arguments are root, port and
optionally `nio` for the event-loop transport):

```
mvn -q -pl gleipnir-examples dependency:build-classpath -Dmdep.outputFile=cp.txt
java -cp "gleipnir-examples/target/classes:$(cat cp.txt)" \
    dev.gleipnir.examples.http.HttpFileServer . 8080
curl -i http://localhost:8080/README.md
```

On Windows use `;` instead of `:` in the classpath. The other mains are
`dev.gleipnir.examples.websocket.WebSocketEchoServer` (port, `nio`, `deflate`) and
`dev.gleipnir.examples.udp.UdpEchoServer` (port, `nio`).

### Example: a line-based chat-style protocol

A protocol is a pipeline: framing, then decoding to messages, then your logic. This server
answers each line with its upper-case form; the client side uses the same pipeline.

```java
Transport transport = new VirtualThreadTransport();

Server server = transport.bind(new InetSocketAddress(7000), TransportConfig.defaults(),
    channel -> channel.pipeline()
        .addLast(DelimiterFrameDecoder.lines(1024))   // split the byte stream into lines
        .addLast(new StringDecoder())                 // frame -> String
        .addLast(new StringEncoder())                 // String -> bytes
        .addLast(new ChannelHandler() {
          @Override
          public void channelRead(ChannelContext ctx, Object msg) {
            ctx.writeAndFlush(((String) msg).toUpperCase() + "\n");
          }
        }));

// ... later
server.close();
```

`nc localhost 7000` then works as a client. For a binary protocol see
`gleipnir-examples/.../kv`: length-prefixed frames, sealed request and response types, and a
`KeyValueClient`. The same handlers run on every transport, so they can be unit-tested without a
socket using `EmbeddedChannel` and `FragmentationHarness` from `gleipnir-core`'s `testing` package.

### Example: HTTP/1.1 and HTTP/2 on one port, with TLS

```java
HttpHandler handler = request -> switch (request.path()) {
  case "/" -> HttpResponse.text(200, "hello");
  default -> HttpResponse.text(404, "not found");
};

// cleartext, HTTP/1.1 and HTTP/2 (prior knowledge or h2c upgrade)
Http2Server.start(transport, new InetSocketAddress(8080), TransportConfig.defaults(), handler);

// TLS with ALPN: h2 or http/1.1 chosen by the client
Tls.bind(transport, sslContext,
    TlsOptions.defaults().withApplicationProtocols("h2", "http/1.1"),
    new InetSocketAddress(8443), TransportConfig.defaults(),
    Http2Server.initializer(HttpLimits.defaults(), handler));
```

`gleipnir-tls/src/test` and `gleipnir-http2/src/test` contain complete working setups, including
how the tests build an `SSLContext` from a self-signed keystore.

## One handler API, two transports

```java
Transport transport = new VirtualThreadTransport();   // or: new NioTransport()

Server server = transport.bind(new InetSocketAddress(8080), TransportConfig.defaults(),
    channel -> channel.pipeline()
        .addLast(DelimiterFrameDecoder.lines(1024))
        .addLast(new StringDecoder())
        .addLast(new StringEncoder())
        .addLast(new ChannelHandler() {
          @Override
          public void channelRead(ChannelContext ctx, Object msg) {
            ctx.writeAndFlush("you said: " + msg + "\n");
          }
        }));
```

Switching transports is that one line. Every example server, codec, TLS and the HTTP and
WebSocket modules run unchanged on both, and the test suite runs them on both.

- **Virtual-thread transport** (default): one virtual thread per connection, blocking reads, writes
  that block when the peer is slow (that is its backpressure). Easy to write, read and debug.
- **Event-loop transport**: a few threads, each running an NIO `Selector`, serve thousands of
  connections. Handlers run on the loop thread and must not block. Writes are queued; a channel
  reports `isWritable() == false` above the high watermark and fires
  `channelWritabilityChanged` when it drains below the low one.

### Modules

| Module | Contents |
|---|---|
| `gleipnir-core` | `Buffer`, channel, pipeline, handlers, framing codecs, pooled buffers, UDP `Datagram`, test utilities |
| `gleipnir-transport-vthread` | virtual-thread transport |
| `gleipnir-transport-nio` | event-loop transport |
| `gleipnir-transport-linux` | event-loop transports on Linux `epoll` and `io_uring`, bound with the foreign function API (no JDK selector) |
| `gleipnir-tls` | TLS: `SSLSocket` on virtual threads, `SSLEngine` handler on the event loop |
| `gleipnir-http` | HTTP/1.1 server, client, static file handler |
| `gleipnir-http2` | HTTP/2 server (HPACK, flow control, ALPN `h2`) for the same handler as the HTTP/1.1 server |
| `gleipnir-websocket` | RFC 6455 server and client, optional `permessage-deflate` |
| `gleipnir-examples` | echo, chat, key-value protocol, HTTP file server, WebSocket echo, and the cross-transport tests |
| `gleipnir-bench` | JMH benchmarks and a Gleipnir-versus-Netty HTTP server for `wrk` |

### Buffers

`Buffer` has separate read and write indices, growth on demand, zero-copy slices and helpers for
integers, variable-length integers and strings. Heap buffers are the default and need no release.
`PooledBufferAllocator` is opt-in: size-classed off-heap memory (FFM `MemorySegment`), reference
counting, and leak detection that logs the stack trace of where an unreleased buffer was
allocated.

```java
TransportConfig config = TransportConfig.builder()
    .allocator(new PooledBufferAllocator())
    .readIdleTimeout(Duration.ofSeconds(30))
    .maxConnections(10_000)
    .build();
```

### TLS

```java
Server server = Tls.bind(transport, sslContext, address, config, initializer);
Channel client = Tls.connect(transport, clientContext, address, config, initializer);
```

Handlers added by the initializer see plaintext on both transports.

### HTTP and WebSocket

```java
HttpServer.start(transport, address, config, request -> HttpResponse.text(200, "hello"));

WebSocketServer.start(transport, address, config, request -> new WebSocketListener() {
  @Override
  public void onText(WebSocketSession session, String text) {
    session.sendText(text);
  }
});
```

`WebSocketConfig.defaults().withCompression(true)` turns on `permessage-deflate` (RFC 7692) on
either side. An offer with `server_max_window_bits` below 15 is accepted: the server then
compresses with its own small-window deflate (`SmallWindowDeflater`, greedy LZ77 with the fixed
Huffman code), which gives a lower ratio than zlib. With 15 or no such parameter the JDK deflater
is used.

### HTTP/2

```java
Http2Server.start(transport, address, config, request -> HttpResponse.text(200, "hello"));
```

The same `HttpHandler` serves HTTP/1.1 and HTTP/2; a connection is recognised by its first bytes
(the HTTP/2 client preface), so one port speaks both. Over TLS, configure
`TlsOptions.defaults().withApplicationProtocols("h2", "http/1.1")` and pass
`Http2Server.initializer(...)` to `Tls.bind`. `Http2Server.http2OnlyInitializer(...)` rejects
anything else with GOAWAY. Each request runs on its own virtual thread, so a slow handler does
not hold up the other streams of the connection.

A cleartext HTTP/1.1 request with `Upgrade: h2c` and a valid `HTTP2-Settings` header switches the
connection to HTTP/2 and is answered on stream 1 (RFC 7540 section 3.2, deprecated by RFC 9113);
a request with a missing or malformed `HTTP2-Settings` is served as plain HTTP/1.1.

Server push is off by default. Pass a `PushPolicy` to choose resources to push along with a
`GET` response:

```java
Http2Server.start(transport, address, config, HttpLimits.defaults(), handler,
    (request, response) -> request.path().equals("/") ? List.of("/style.css") : List.of());
```

Each path is run through the same handler as a `GET` and sent in a promised stream. Nothing is
pushed if the client set `SETTINGS_ENABLE_PUSH` to 0, and at most 16 resources per response.

### UDP

```java
Channel udp = transport.bindDatagram(address, config, channel -> channel.pipeline().addLast(handler));
udp.writeAndFlush(new Datagram(peer, buffer));   // inbound datagrams arrive as Datagram messages
```

### Native Linux transports: epoll and io_uring

`EpollTransport` replaces the JDK selector with `epoll_wait`, `eventfd` and the socket system calls
called through the foreign function API. `IoUringTransport` goes one step further: each loop
submits accepts, receives and sends to an `io_uring` and handles their completions. Both run the
same handlers as the other transports and need Linux and `--enable-native-access=ALL-UNNAMED` (or
the module name). `IoUringTransport` also needs Linux 5.11 or newer and an environment that allows
the `io_uring` system calls; container runtimes often block them, and `isAvailable()` then returns
false.

## Building

Java 25 and Maven. `mvn verify` formats-checks, lints, enforces the zero-dependency rule and runs
all tests. `mvn com.spotify.fmt:fmt-maven-plugin:format` applies the code format. After cloning run
`git config core.hooksPath .githooks` to enable the commit hooks.

## Design decisions

### D1. One handler API for two transports

Both transports drive the same `ChannelHandler` pipeline. The price is that handlers must tolerate
both threading models: on the event loop everything for one channel runs on one thread; on virtual
threads, writes and user events (idle timeouts, shutdown) can come from other threads. Handlers
that keep mutable state across calls should say which they assume. In exchange, protocol code is
written and tested once, and the two models can be compared on the same workload.

### D2. Blocking first, event loop optional

Virtual threads make blocking code cheap enough for most services, and the code stays readable with
normal stack traces. The event loop is there for very high connection counts and for measuring.

### D3. Pooling is opt-in

Reference counting is the hardest part of Netty to use correctly, so Gleipnir does not require it.
Pooled buffers have a fixed capacity and decoders copy incoming bytes into a heap cumulation, so
pooling affects only the transport read buffers and outbound buffers. See the measurements below
before turning it on.

### D4. TLS: blocking is simpler

`SslSocketUpgrader` (virtual threads) is 60 lines. `SslHandler` (event loop) is about 400 and is a
state machine over `NEED_WRAP`, `NEED_UNWRAP` and `NEED_TASK` with a reentrancy rule: a handler may
call `close()` from inside a read, so closing must wait until pending data and `close_notify` have
been wrapped. Same behaviour, same tests, a factor of about seven in code.

### D5. Strict HTTP parsing

The parser rejects bare LF, whitespace before the header colon, obsolete line folding, control
characters, a message with both `Content-Length` and `Transfer-Encoding`, conflicting
`Content-Length` values and unknown transfer codings, because lenient parsing is what enables
request smuggling. After a request with an `Upgrade` header (and after a `101` response) the parser
stops, so the first WebSocket frames sent right behind the handshake are not misread as HTTP.

## Testing

- Every decoder runs through `FragmentationHarness`: the same bytes fed whole, one at a time, split
  at every position and split randomly must give identical results and errors.
- `TransportParityTest` and friends run every example on the virtual-thread and NIO transports, and
  on `epoll` and `io_uring` when the tests run on Linux (`io_uring` only where the kernel and the
  container allow it).
- Failure tests: peer disconnecting mid-message, half-closed connections, slow readers, oversized
  frames, malformed HTTP, TLS handshake failures and timeouts, connection limit, double release
  and use after release of pooled buffers, write to a closed channel.
- Interop: JDK `HttpClient` (HTTP/1.1 and HTTP/2 with ALPN), `HttpServer`, `HttpsURLConnection`,
  `SSLSocket`/`SSLServerSocket`, `java.net.http.WebSocket` and `DatagramSocket` against Gleipnir.
- HPACK is checked against the examples of RFC 7541 appendix C.
- Pooled-buffer leak tests assert that no buffer is outstanding after load, abrupt disconnects and
  protocol errors, on every transport and with TLS.
- Not part of `mvn verify`, run by hand in Docker: the Autobahn WebSocket suite, `h2spec` for
  HTTP/2, and the `epoll` and `io_uring` suites on Linux (`mvn verify -pl gleipnir-examples -am`
  inside a JDK 25 container started with `--security-opt seccomp=unconfined`, which Docker's
  default profile otherwise blocks `io_uring`). On Docker Desktop (WSL2 kernel 5.15) that run is 214
  tests on four transports, all passing, twice in a row; `-pl gleipnir-tls -am` runs the TLS suite
  (TLS 1.2 and 1.3, mutual auth, HTTPS) on the same four transports.

## Limits and non-goals

- No HTTP/3 (QUIC has no JDK API and would need its own implementation), and no `io_uring`
  features beyond plain single-shot accept, connect, receive and send (no multishot, registered
  buffers or zero-copy; multishot receive and zero-copy send need Linux 6.0, and the kernel used
  here is 5.15, so they could not be tested).
- HTTP/2 push and `h2c` upgrade are tested with the JDK `HttpClient` (cleartext) and raw frames.
  No other client was tried, and `h2spec` does not cover either.
- Not a web framework: no routing, JSON or dependency injection.
- HTTP bodies are read fully into memory (bounded by `HttpLimits`), and the static file handler
  reads whole files. Streaming bodies are not supported.
- HTTP/2 handlers run on a virtual thread per request with no limit besides the 100 concurrent
  streams the server announces; response writes are serialised by a lock on the connection.
- A peer that half-closes its sending side is treated as closed.
- Compression with `server_max_window_bits` below 15 uses a simple deflate encoder (fixed Huffman
  codes, hash-chain search limited to 32 candidates), so its output is larger than zlib's. Text in a
  compressed message is checked for UTF-8 after decompression, not while it arrives.
- On the event-loop transports, TLS delegated tasks (certificate validation) run inline on the loop
  thread.
- The `epoll` and `io_uring` transports have only been run on Linux x86-64 (Docker Desktop, WSL2
  kernel 5.15). On AArch64 only `epoll`, and only under QEMU user-mode emulation in Docker, has run (the parity and UDP suites pass; `io_uring` is unavailable there); it has not run on real ARM hardware. TLS runs on
  both (`SslHandler` is transport-independent) and passes the whole `gleipnir-tls` suite there.
- The native memory of a closed `io_uring` channel is released when its last in-flight operation has
  completed, not when the channel closes.

## Measurements

All numbers come from one Windows 10 machine (12 logical cores, JDK 25), with Linux runs in Docker
Desktop (WSL2, kernel 5.15). They are single runs unless stated, so treat differences under about
20% as noise.

### Autobahn WebSocket suite

Both the virtual-thread and the event-loop transport ran the whole suite (groups 1-13, with
`permessage-deflate` enabled on the server) against the WebSocket echo server. Each transport:

| groups | result |
|---|---|
| 1-10 (protocol, fragmentation, UTF-8, close handling, limits) | 301 cases: 298 `OK`, 3 `INFORMATIONAL` (graded as informational by the suite), none `NON-STRICT`, none failed |
| 12 (compression, fragmentation and limits) | 90 `OK` |
| 13 (compression with parameters) | 126 `OK` |

Group 13 first had 36 `UNIMPLEMENTED` cases (13.3.x and 13.5.x), which offer
`server_max_window_bits=9` and similar windows below 15 that the JDK deflater cannot produce. After
`SmallWindowDeflater` was added, groups 12 and 13 were run again on the virtual-thread transport
only: all 216 cases are `OK`, with close behaviour `OK`. The event-loop transport shares the same
compression code but was not rerun against the suite. Groups 1-10 were not rerun after this change
either; it does not touch uncompressed traffic. The suite was run in several batches because the
Docker-to-host connection on Docker Desktop times out between batches (the server stayed healthy).

### HTTP/2 conformance (h2spec)

`h2spec` 2.x in strict mode against the HTTP/2-only server: 147 of 147 tests pass on the
virtual-thread transport and on the NIO event-loop transport.

### Allocation and echo latency (JMH, `gleipnir-bench`)

| allocate + fill + release | heap | pooled |
|---|---|---|
| 256 B | 37 ns | 144 ns |
| 4 KB | 761 ns | 301 ns |
| 64 KB | 7.9 us | 4.3 us |

Echo round trip on one persistent loopback connection (microseconds): the event-loop transport
took 40 us (64 B) and 46 us (8 KB), the virtual-thread transport 54 us and 64 us. Pooled and heap
buffers were within noise of each other (41 vs 40 us, 45 vs 46 us). Conclusion for D3: pooling
helps only for large buffers in a micro-benchmark and does nothing measurable for the echo path,
so it stays opt-in.

### HTTP load, Gleipnir versus Netty

`wrk` 4.1 with `-t4 -c256`, a 5 s warm-up and a 12 s measured run, against a 1 KB response. `wrk`
and the server run in the same Linux container (12 CPUs shared between them, loopback, no NAT), with
`BenchServer` using 4 event-loop threads for the event-loop servers and Netty 4.1, and a listen
backlog of 1024 for all of them. Three rounds each, in one session, with `io_uring` allowed by
`--security-opt seccomp=unconfined`:

| server | requests/s (3 rounds) | p99 latency |
|---|---|---|
| Gleipnir virtual threads | 131.3k / 144.9k / 127.3k | 14-19 ms |
| Gleipnir NIO event loop | 113.9k / 171.7k / 176.0k | 10-18 ms |
| Gleipnir `epoll` | 167.3k / 196.4k / 194.1k | 10-13 ms |
| Gleipnir `io_uring` | 127.5k / 129.8k / 139.5k | 12-17 ms |
| Netty 4.1 (NIO) | 111.9k / 134.5k / 124.6k | 369 / 57 / 39 ms |

What this does and does not show. The earlier Docker Desktop NAT ceiling (about 10,000 requests/s)
is gone, and every Gleipnir transport is in the same range as this Netty configuration; the `epoll`
transport was the fastest in all three rounds. Run-to-run variance is large (the NIO server's first
round is 35% below its others), so only differences well beyond that are meaningful. Every server
had some rounds with 125-250 `wrk` "timeouts" among the 256 connections. They are not slow
requests: a repeat with `--timeout 30s` (nio, epoll, Netty, three rounds each) still reported up to
250 while the maximum latency was 40-230 ms, and the count never exceeded the connection count. That
is consistent with `wrk` counting requests that are still in flight when its 12 s run ends; I did not
verify that in `wrk`'s source. The Netty pipeline in `BenchServer` (`HttpServerCodec`,
`HttpObjectAggregator`, one handler) is not tuned, the `io_uring` transport uses only single-shot
operations with a copy per send, and nothing here was repeated on another machine or kernel. It
supports "the same order of magnitude as Netty on a small HTTP workload", not "faster than Netty".
Reproduce with `BenchServer <vthread|nio|epoll|iouring|netty> <port> 4` from the `gleipnir-bench`
test classpath.
