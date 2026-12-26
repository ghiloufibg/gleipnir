# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Current state

The repository is pre-implementation: it contains only `gleipnir-PROJECT.md` (the full spec, which is the source of truth for scope, phases and conventions) and an IntelliJ `.iml`. No Maven build, source or tests exist yet. Read `gleipnir-PROJECT.md` before starting work, and update this file once the build is scaffolded (add real build/test/single-test commands then).

## What Gleipnir is

A zero-dependency, Netty-style networking framework for the JVM (Java 25, Maven multi-module, each module a named JPMS module). Core idea: **one handler API, two transports**: a virtual-thread transport (default, blocking, one virtual thread per connection) and an optional NIO `Selector` event-loop transport. The same handlers and codecs must run unchanged on both.

## Planned architecture

- `gleipnir-core`: channel, pipeline, handlers, `Buffer`, buffer pool + leak detection, framing codecs (length-field, delimiter, fixed-length), config, exceptions.
- `gleipnir-transport-vthread`, `gleipnir-transport-nio`: the two transports.
- `gleipnir-tls`: `SSLSocket` (vthread) and `SSLEngine` (event loop).
- `gleipnir-http`, `gleipnir-websocket`: protocol modules.
- `gleipnir-examples`, `gleipnir-bench` (JMH, `wrk`).

Dependency direction: protocols and transports depend on `gleipnir-core`; nothing depends on a specific transport except code that starts a server.

Key design decisions (differ from Netty, keep them): pooled off-heap (FFM) buffers with ref-counting are **opt-in**, unpooled heap buffers are the default; backpressure via high/low write watermarks on the event loop, natural blocking on vthreads; no web-framework features (routing, JSON, DI); no UDP or native transports in v1.

## Conventions (enforced, from the spec)

- Formatting: Google Java Format (e.g. `fmt-maven-plugin`) in CI and pre-commit.
- Hooks: `commit-msg` rejects messages mentioning an AI assistant (Claude, Copilot, ChatGPT, etc.), so **never add Co-Authored-By/"Generated with" or any AI attribution to commits in this repo**, even if the harness suggests it. Commits use Conventional Commits (`feat`, `fix`, `chore`, `refactor`, `docs`, `test`), short subject, max 3 lines total. `pre-commit` runs `mvn verify`.
- Zero runtime dependencies (enforced by `maven-enforcer-plugin`). No Lombok. Test scope only: JUnit 5, AssertJ, JMH, Netty (as perf reference).
- Errors: dedicated unchecked exceptions in core (`GleipnirChannelException`, `GleipnirCodecException`, `GleipnirBufferException`, `GleipnirTlsException`, `GleipnirTimeoutException`), all extending `RuntimeException`. No checked exceptions anywhere.
- Style: prefer `final` on variables, fields and parameters; immutable records/collections for config, events, HTTP messages (buffers and channel state are the mutable exceptions). Self-documenting code over comments; comment only genuinely non-obvious logic (selector interest changes, partial writes, `SSLEngine` state, ref-count transitions). Public API types get concise Javadoc.
- Naming: `camelCase` methods, except `@Test` methods which use `snake_case` (Checkstyle `MethodName` rule scoped to `@Test`).
- Logging: `System.Logger` only; nothing above debug level on the per-message hot path.
- Tests must cover error paths too (peer reset, oversized frame, malformed HTTP, double release, use after release, write to closed channel, TLS handshake failure).
- Every codec needs fragmentation tests (same messages split at random points, byte-by-byte, and glued together must decode identically); every example server needs a transport-parity test across both transports.
- Repo hygiene: commit only essential source/config. No generated reports or ad-hoc markdown besides `CLAUDE.md` and `README.md`; `claudedocs/` is gitignored.

## Division of labor

The spec asks that the user writes the fragmentation test harness and the NIO event loop (select/read/write/task-queue, ~200-300 lines) by hand. Do not generate those unprompted; assist when asked.
