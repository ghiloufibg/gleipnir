# Gleipnir

A lightweight networking framework for the JVM, built for small and medium needs: TCP servers and clients, custom binary protocols, HTTP/1.1 and WebSocket, with a small Netty-style handler API, zero dependencies and a choice of two I/O models behind the same code.

## Goal

Understand how high-performance network servers work by building the core of a framework like Netty yourself: event loops, a handler pipeline, buffer management, framing, backpressure and TLS.

And make it a genuinely useful alternative for the many projects that don't need Netty's full power: internal services, custom protocols, tools, test servers and embedded servers in libraries, where Netty's size, complexity and dependency footprint are more than the job requires.

## Positioning

Gleipnir is not a Netty replacement. Netty is battle-tested, extremely fast and covers dozens of protocols; for very high-scale systems it remains the right choice.

Gleipnir aims at a different point:

| | Netty | Gleipnir |
|---|---|---|
| Size | Large, many modules | Small: one core module plus optional codecs |
| Dependencies | Several modules, optional native libraries | Zero, JDK only |
| Default I/O model | Event loops (asynchronous) | Virtual threads (blocking, simple), event loop optional |
| Learning curve | Steep: event loops, reference counting, futures everywhere | Gentle: write handlers like plain blocking code |
| Debugging | Async stack traces | Normal stack traces with the default transport |
| Target | Very high scale, fine-grained control | Small to medium services and tools |

**The design idea that makes it interesting: one handler API, two transports.**

- **Virtual-thread transport** (default): one virtual thread per connection, simple blocking reads and writes. Easy to write, read and debug, and enough for most needs.
- **Event-loop transport** (optional): a few threads with NIO `Selector`s serving thousands of connections each, for very high connection counts and tight memory budgets.

The same handlers and codecs run on both. Switching is one line of configuration, which also makes Gleipnir a precise tool for comparing the two models on your own workload.

## Non-goals

- Not built on Netty, Mina, Vert.x or any networking library. The framework itself is the learning target. Netty is allowed only in test scope, as a performance reference.
- Not a web framework. No routing, no JSON, no dependency injection. Gleipnir provides the server underneath; frameworks can be built on top.
- No native transports (`epoll`, `io_uring`) in v1. They are stretch goals.
- No UDP in v1.

## Host language

**Java 25** (LTS).

- **Virtual threads**: the default transport, one per connection. Since JDK 24, `synchronized` no longer pins virtual threads, so handlers can use ordinary locking.
- **NIO (`Selector`, `SocketChannel`)**: the event-loop transport.
- **FFM API (`MemorySegment`, `Arena`)**: off-heap buffer memory with explicit lifetimes, as the foundation of the buffer pool.
- **`SSLEngine` / `SSLSocket`**: TLS for both transports.
- **Scoped values**: per-connection context (remote address, attributes) without `ThreadLocal`.
- **Sealed interfaces and records**: pipeline events, configuration and HTTP messages.
- **JPMS**: Gleipnir ships as named modules with a minimal exported API, so it works cleanly with `jlink` images.

## Core concepts

### Channel
One connection. Read, write, close, remote and local address, attributes, and a writability flag for backpressure. The same interface on both transports.

### Pipeline and handlers
Each channel has a pipeline: an ordered chain of handlers. Inbound handlers process data coming in (bytes → frames → messages); outbound handlers process data going out (messages → bytes). Handlers are small, reusable and testable alone. Events: channel active, message read, write, exception, channel inactive.

### Buffers
A `Buffer` type replacing `ByteBuffer` for protocol work: separate read and write positions, growth on demand, slicing without copying, and helpers for reading and writing integers, variable-length integers and strings.

Two allocation strategies:
- **Unpooled heap buffers** by default: simplest, managed by the GC, no release needed. With the virtual-thread transport this is usually enough.
- **Pooled off-heap buffers**, opt-in: size-classed pools over FFM memory, with reference counting and **leak detection**. When a pooled buffer is garbage collected without being released, Gleipnir logs where it was allocated.

Making pooling opt-in rather than mandatory is a deliberate difference from Netty: reference counting is the hardest part of Netty to use correctly, and most small services don't need it.

### Framing codecs
Every TCP protocol must split a byte stream into messages. Built in:
- length-field based (length prefix of 1, 2, 4 or 8 bytes, or variable-length integer),
- delimiter based (for example newline-terminated lines),
- fixed length.

All codecs must work when a message arrives split into any number of pieces, or when many messages arrive in one read.

### Backpressure
When a peer reads slowly, outgoing data piles up. Each channel has high and low write-buffer watermarks: above the high mark it becomes "not writable" and handlers are notified so they stop producing; below the low mark it becomes writable again. With the virtual-thread transport, writes simply block, which gives natural backpressure.

### Timeouts and lifecycle
Idle timeouts (read, write, both), connection limits, graceful shutdown that stops accepting, drains in-flight work with a deadline, then closes.

## Protocol modules

- **`gleipnir-http`**: HTTP/1.1 server and client: request and response parsing, keep-alive, chunked transfer encoding, request size limits, and a minimal static-file handler.
- **`gleipnir-websocket`**: WebSocket upgrade, framing, fragmentation, ping/pong, close handshake.
- **Stretch**: HTTP/2.

## Architecture

- `gleipnir-core`: channel, pipeline, handlers, buffers, buffer pool, leak detection, codecs, configuration, exceptions.
- `gleipnir-transport-vthread`: virtual-thread transport.
- `gleipnir-transport-nio`: event-loop transport with `Selector`, event loop groups, task scheduling on loops.
- `gleipnir-tls`: TLS handler over `SSLEngine` for the event loop, and `SSLSocket` for virtual threads.
- `gleipnir-http`: HTTP/1.1 codec, server and client.
- `gleipnir-websocket`: WebSocket codec and handshake.
- `gleipnir-examples`: echo server, chat server, a small key-value protocol, an HTTP file server.
- `gleipnir-bench`: JMH micro-benchmarks and `wrk`-based load scenarios.

Dependency direction: protocols and transports → `gleipnir-core`. Nothing depends on a specific transport except the code that starts a server.

## Phases

### Phase 1: Core and virtual-thread transport (weeks 1–2)
- Buffer type, channel, pipeline, handler API.
- Virtual-thread server and client.
- Length-field, delimiter and fixed-length codecs.
- Echo server and a line-based chat server as first end-to-end tests.

### Phase 2: Event-loop transport (weeks 3–4)
- NIO event loop, event loop group, connection distribution across loops.
- Non-blocking reads and writes with partial-write handling.
- Backpressure with watermarks; idle timeouts; graceful shutdown.
- The same example servers running unchanged on both transports.

### Phase 3: Buffers and memory (week 5)
- Pooled off-heap buffers over FFM with size classes.
- Reference counting and leak detection with allocation-site reporting.
- Benchmarks: heap vs pooled, on both transports.

### Phase 4: TLS (week 6)
- TLS on the virtual-thread transport via `SSLSocket`.
- TLS on the event-loop transport via `SSLEngine`, including handshake, renegotiation edge cases and close-notify.
- This phase shows most clearly how much simpler the blocking model is.

### Phase 5: HTTP and WebSocket (weeks 7–8)
- HTTP/1.1 server and client with keep-alive and chunked encoding.
- WebSocket upgrade and framing.
- Load tests against an equivalent Netty server, published in the README.

### Phase 6: Stretch goals
- Native `epoll` transport through FFM, then `io_uring`.
- HTTP/2 server.
- UDP support.
- A guide in the README: "when to use the event-loop transport", based on the project's own measurements.

## Testing

- **Fragmentation tests**: every codec is fed the same messages split at random points, one byte at a time, and glued together. The decoded result must always be identical. This is where most network bugs hide.
- **Transport parity tests**: every example server runs on both transports and must give identical results.
- **Standard conformance suites**: the Autobahn test suite for WebSocket (the reference suite used by most WebSocket implementations), and HTTP/1.1 parsing tests for malformed and edge-case requests.
- **Load tests**: `wrk` against the HTTP server, with thousands of connections, on both transports, compared with an equivalent Netty server on the same machine.
- **Leak tests**: after long load tests with pooled buffers, no buffer may remain unreleased.
- **Failure tests**: client disconnecting mid-message, half-closed connections, slow readers, oversized frames, TLS handshake failures, connection limit reached.

## Working with Claude Code

- **Write the fragmentation test harness yourself.** It is the safety net for every codec Claude generates.
- **Write the event loop by hand**: the select, read, write and task-queue loop, about 200–300 lines. It is the heart of the event-driven model, and the part worth understanding line by line.
- **Keep a decision record** for each design choice where Gleipnir differs from Netty (optional pooling, two transports, blocking-first API), with the measurements that support it.

## Tooling & conventions

- **Build tool**: Maven.
- **Code formatting**: Google Java Format, enforced (e.g. `fmt-maven-plugin`), run in CI and as a pre-commit hook.
- **Git hooks**:
  - `commit-msg` hook rejecting any commit message that mentions an AI assistant (Claude, Copilot, ChatGPT, etc.).
  - Commit messages follow Conventional Commits style: prefix (`feat`, `fix`, `chore`, `refactor`, `docs`, `test`, ...), short subject, max 3 lines total.
  - `pre-commit` hook running `mvn verify` (build + tests) and blocking the commit on failure.
- **Code style**: clean, self-documenting code (clear names, small methods) preferred over Javadoc/comments. Add a comment only where logic is genuinely complex or non-obvious (e.g. selector key interest changes, partial writes, `SSLEngine` state handling, reference-count transitions). Applies to test code as well as production code. Public API types are the exception: as a library, Gleipnir documents its public API with concise Javadoc.
- **Naming convention**: standard Java `camelCase` for all regular methods. Only test methods annotated `@Test` use `snake_case`, for readable test names. Enforced via a Checkstyle `MethodName` rule scoped to `@Test`-annotated methods, not Google Java Format.
- **Test coverage**: tests must cover both normal/happy paths and exception/error paths (e.g. peer reset, oversized frame, malformed HTTP request, buffer released twice, use after release, write to closed channel, TLS handshake failure), not just the success case.
- **Error types**: Gleipnir-specific failures use dedicated unchecked exception types in `gleipnir-core` (e.g. `GleipnirChannelException`, `GleipnirCodecException`, `GleipnirBufferException`, `GleipnirTlsException`, `GleipnirTimeoutException`), all extending `RuntimeException`. No checked exceptions anywhere in the project.
- **Immutability**: immutable data structures (records, `List.of`/unmodifiable collections) preferred over mutable ones wherever feasible: configuration, events, HTTP messages. Deliberate exceptions: buffers and channel state are mutable by nature, each owned by one connection.
- **References**: use `final` for variables, fields, and parameters wherever possible.
- **Dependencies**: zero runtime dependencies, enforced by `maven-enforcer-plugin`. A networking library that pulls in dependencies defeats its purpose. No Lombok. Test scope only: JUnit 5, AssertJ, JMH, and Netty as a performance reference.
- **Logging**: the JDK's `System.Logger`, so Gleipnir adds no logging dependency to applications. Users who prefer SLF4J route it through the standard SLF4J bridge. No logging on the per-message hot path above debug level.
- **Project structure**: multi-module Maven project, as listed in Architecture, each module a named JPMS module.
- **Repo hygiene**: commit only essential source code and config files. No generated reports or ad-hoc markdown files, except `CLAUDE.md` and `README.md`. A `claudedocs/` folder is gitignored.

## Naming

Norse/Viking naming line, consistent with the other projects. *Gleipnir* is the ribbon the dwarves forged to bind the wolf Fenrir. It was as thin and light as silk, yet stronger than any iron chain, and nothing could break it. That is the promise of this framework: lightweight, yet strong enough for real workloads.
