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
| `gleipnir-core` | `Buffer`, channel, pipeline, handlers, framing codecs, pooled buffers, test utilities |
| `gleipnir-transport-vthread` | virtual-thread transport |
| `gleipnir-transport-nio` | event-loop transport |
| `gleipnir-tls` | TLS: `SSLSocket` on virtual threads, `SSLEngine` handler on the event loop |
| `gleipnir-http` | HTTP/1.1 server, client, static file handler |
| `gleipnir-websocket` | RFC 6455 server and client |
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
- `TransportParityTest` and friends run every example on both transports.
- Failure tests: peer disconnecting mid-message, half-closed connections, slow readers, oversized
  frames, malformed HTTP, TLS handshake failures and timeouts, connection limit, double release
  and use after release of pooled buffers, write to a closed channel.
- Interop: JDK `HttpClient`, `HttpServer`, `HttpsURLConnection`, `SSLSocket`/`SSLServerSocket`
  and `java.net.http.WebSocket` against Gleipnir in both directions.
- Pooled-buffer leak tests assert that no buffer is outstanding after load, abrupt disconnects and
  protocol errors, on both transports and with TLS.

## Limits and non-goals

- No HTTP/2, no WebSocket `permessage-deflate` (the Autobahn compression groups 12 and 13 are not
  run), no UDP, no native transports (`epoll`, `io_uring`).
- Not a web framework: no routing, JSON or dependency injection.
- HTTP bodies are read fully into memory (bounded by `HttpLimits`), and the static file handler
  reads whole files. Streaming bodies are not supported.
- A peer that half-closes its sending side is treated as closed.
- WebSocket frame payloads are validated when the whole frame has arrived, not byte by byte inside
  one frame (see the two non-strict Autobahn results below).
- On the event-loop transport, TLS delegated tasks (certificate validation) run inline on the loop
  thread.

## Measurements

All numbers come from one Windows 10 machine (12 logical cores, JDK 25) and are single runs, so
treat differences under about 20% as noise.

### Autobahn WebSocket suite (virtual-thread transport, groups 1-10)

301 cases ran against the WebSocket echo server: 299 `OK`, 2 `NON-STRICT` (6.4.3 and 6.4.4), no
failures. Groups 12 and 13 (`permessage-deflate`) are not implemented and were excluded. The two
non-strict cases send invalid UTF-8 split across chops of one frame; Gleipnir rejects the message
with 1007 only once the frame is complete, where the suite prefers an immediate failure. The suite
was run in several batches because the Docker-to-host connection on Docker Desktop timed out
between batches (the server stayed healthy). The event-loop transport is covered by the same
protocol tests in `WebSocketIntegrationTest` but was not run through Autobahn.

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

`wrk -t4 -c256 -d12s` against a 1 KB response, with `wrk` in Docker and the servers on the host
(`BenchServer`, 4 event-loop threads for `nio` and Netty 4.1):

| server | requests/s (2 runs) | p99 latency |
|---|---|---|
| Gleipnir virtual threads | 10,510 / 9,852 | 55 / 51 ms |
| Gleipnir event loop | 11,732 / 10,214 | 48 / 50 ms |
| Netty 4.1 | 9,254 / 10,729 | 85 / 51 ms |

All three sit at about 10,000 requests/s, which is the throughput ceiling of the Docker Desktop
network path, not of the servers. **This test does not separate them**, and it does not support any
claim that Gleipnir matches Netty's throughput. A meaningful comparison needs `wrk` on a separate
machine or on Linux without the Docker NAT. Reproduce with `BenchServer <vthread|nio|netty> <port>
4` from the `gleipnir-bench` test classpath.
