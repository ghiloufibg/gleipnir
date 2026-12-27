# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

`gleipnir-PROJECT.md` is the original spec (goals, non-goals, phases, conventions); `README.md` explains the framework, its decision records and benchmark results.

## Commands

Java 25 and Maven. The first thing after cloning is `git config core.hooksPath .githooks` (the hooks live in `.githooks/`).

```
mvn verify                                  # everything: format check, checkstyle, enforcer, all tests
mvn com.spotify.fmt:fmt-maven-plugin:format # apply google-java-format (verify fails on unformatted code)
mvn verify -pl gleipnir-http -am            # one module plus the modules it depends on
mvn verify -pl gleipnir-examples -am -Dtest=TransportParityTest -Dsurefire.failIfNoSpecifiedTests=false   # one test class
mvn install -DskipTests                     # needed before running benchmarks or the example mains
mvn -pl gleipnir-bench exec:exec -Dbench=EchoRoundTripBenchmark   # JMH, pattern is a regex
```

- Always use `-am` with `-pl`. Without it Maven resolves sibling modules from `~/.m2`, which is stale after any change in `core`, and tests fail in confusing ways.
- `.mvn/jvm.config` carries the `--add-exports` flags google-java-format needs on JDK 25. Do not remove it.
- `pre-commit` runs `mvn -q -B verify` (about 1 minute); `commit-msg` enforces Conventional Commits, max 3 lines, and rejects any message mentioning an AI assistant. **Never add Co-Authored-By or "Generated with" lines to commits here.**
- Tests for HTTPS/WebSocket interop with JDK clients live in `gleipnir-examples` (classpath mode, so `java.net.http` and `jdk.httpserver` are visible). Modules with a `module-info` run their own tests on the module path and cannot see those JDK modules.
- Long-running manual checks: Autobahn WebSocket suite and `wrk` load tests run in Docker (see README); outputs go to the gitignored `claudedocs/`.

## Architecture

One handler API, two transports. Everything above `gleipnir-core` is transport-agnostic and is tested on both transports; code only picks a transport where it calls `transport.bind(...)` / `connect(...)`.

- `gleipnir-core`
  - `buffer`: `Buffer` is built on `MemorySegment`, so the same class is heap-backed (default, no release needed) or off-heap and reference-counted (`PooledBufferAllocator`, opt-in, with Cleaner-based leak detection that reports the allocation stack). Pooled buffers have fixed capacity; decoders therefore copy incoming bytes into their own heap cumulation and release the original.
  - `channel`: `Channel`/`AbstractChannel`, `ChannelHandler` (single interface for inbound and outbound, every method forwards by default), `DefaultChannelPipeline` (linked list with head = transport, tail = discard/log/close). `Transport`, `Server`, `TransportConfig` are the SPI between protocol code and transports. Calls on a `Channel` from a foreign thread are marshalled onto its `ChannelExecutor`; the event-loop transport therefore runs every pipeline on one thread, while on the virtual-thread transport `inExecutor()` is always true and writes block the caller (that is its backpressure).
  - `codec`: `ByteToMessageDecoder` (cumulation; any split of the input must decode identically) and the length-field / delimiter / fixed-length decoders.
  - `testing`: `EmbeddedChannel` and `FragmentationHarness` are public API on purpose, used by every module's decoder tests.
- `gleipnir-transport-vthread`: one virtual thread per connection, `Socket` streams, shared timer thread for idle timeouts. TLS is done by a `SocketUpgrader` (`SSLSocket`).
- `gleipnir-transport-nio`: hand-rolled `EventLoop` (selector + task queue + scheduled tasks), `EventLoopGroup`, `NioChannel` (outbound queue, partial writes, OP_WRITE interest, watermark-driven writability, flush-before-close), `NioServer` (accept on one loop, round-robin to others).
- `gleipnir-tls`: `Tls.bind/connect` picks `SslSocketUpgrader` on the virtual-thread transport and puts `SslHandler` (a non-blocking `SSLEngine` state machine) first in the pipeline on the event-loop transport. `SslHandler` is reentrancy-sensitive: a `close()` issued from inside a read must wait until its drive loop has wrapped pending data and close_notify.
- `gleipnir-http`: strict HTTP/1.1 parser shared by requests and responses (`HttpMessageDecoder`), `HttpServer`, `HttpClient`, `StaticFileHandler`. Decoders can `suspend()` after a request with `Upgrade` or a `101` response so bytes of the next protocol are not parsed as HTTP; removing the decoder hands them on.
- `gleipnir-websocket`: RFC 6455 frame codec, `WebSocketConnection` (fragmentation, incremental UTF-8 validation, close handshake), upgrade handled in the same pipeline as HTTP.
- `gleipnir-examples`: echo, chat, key-value (sealed request/response types), HTTP file server, WebSocket echo; and the cross-transport parity, lifecycle, backpressure, leak, interop and integration tests.
- `gleipnir-bench`: JMH benchmarks and `BenchServer` (gleipnir vs Netty) in `src/test`; Netty and JMH are test scope only.

## Conventions (enforced by the build or hooks)

- Zero runtime dependencies (`maven-enforcer-plugin` bans compile/runtime scope); test scope allows JUnit 5, AssertJ, JMH, Netty. No Lombok.
- Google Java Format; `final` on variables, fields and parameters; immutable records for configuration and messages.
- Method names are camelCase, except methods annotated `@Test`/`@ParameterizedTest`/`@RepeatedTest`, which must be snake_case (Checkstyle, see `config/`). JUnit lifecycle methods are camelCase.
- Only unchecked exceptions, all extending `GleipnirException` (`GleipnirChannelException`, `GleipnirCodecException`, `GleipnirBufferException`, `GleipnirTlsException`, `GleipnirTimeoutException`).
- `System.Logger` only; nothing above debug level on per-message paths.
- Comments only where logic is non-obvious; public API gets concise Javadoc.
- Repo hygiene: no generated reports or ad-hoc markdown besides `CLAUDE.md` and `README.md`; `claudedocs/` is gitignored.

## Provenance note

The spec intends the fragmentation harness (`core/testing/FragmentationHarness`) and the event loop (`transport-nio/EventLoop`) to be written by hand by the project owner. In the 2026-12-26 milestone run Claude wrote first versions of both at the owner's explicit request ("do not stop until all milestones are done"). Treat them as drafts to be reviewed or rewritten, and do not expand them without being asked.
