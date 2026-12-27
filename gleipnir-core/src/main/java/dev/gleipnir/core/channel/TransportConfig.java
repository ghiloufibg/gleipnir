package dev.gleipnir.core.channel;

import dev.gleipnir.core.GleipnirChannelException;
import dev.gleipnir.core.buffer.BufferAllocator;
import java.time.Duration;

/**
 * Immutable settings shared by servers and clients on both transports. A zero idle timeout means
 * disabled. {@code maxConnections} only applies to servers; {@code connectTimeout} only to clients.
 */
public record TransportConfig(
    int readBufferSize,
    WriteBufferWaterMarks waterMarks,
    Duration readIdleTimeout,
    Duration writeIdleTimeout,
    Duration allIdleTimeout,
    int maxConnections,
    boolean tcpNoDelay,
    int backlog,
    Duration connectTimeout,
    BufferAllocator allocator,
    SocketUpgrader socketUpgrader) {

  public TransportConfig {
    if (readBufferSize <= 0) {
      throw new GleipnirChannelException("readBufferSize must be positive");
    }
    if (maxConnections <= 0) {
      throw new GleipnirChannelException("maxConnections must be positive");
    }
    if (readIdleTimeout.isNegative()
        || writeIdleTimeout.isNegative()
        || allIdleTimeout.isNegative()) {
      throw new GleipnirChannelException("idle timeouts must not be negative");
    }
  }

  public static TransportConfig defaults() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return new Builder()
        .readBufferSize(readBufferSize)
        .waterMarks(waterMarks)
        .readIdleTimeout(readIdleTimeout)
        .writeIdleTimeout(writeIdleTimeout)
        .allIdleTimeout(allIdleTimeout)
        .maxConnections(maxConnections)
        .tcpNoDelay(tcpNoDelay)
        .backlog(backlog)
        .connectTimeout(connectTimeout)
        .allocator(allocator)
        .socketUpgrader(socketUpgrader);
  }

  public boolean hasIdleTimeout() {
    return !readIdleTimeout.isZero() || !writeIdleTimeout.isZero() || !allIdleTimeout.isZero();
  }

  public static final class Builder {
    private int readBufferSize = 8192;
    private WriteBufferWaterMarks waterMarks = WriteBufferWaterMarks.DEFAULT;
    private Duration readIdleTimeout = Duration.ZERO;
    private Duration writeIdleTimeout = Duration.ZERO;
    private Duration allIdleTimeout = Duration.ZERO;
    private int maxConnections = Integer.MAX_VALUE;
    private boolean tcpNoDelay = true;
    private int backlog = 1024;
    private Duration connectTimeout = Duration.ofSeconds(10);
    private BufferAllocator allocator = BufferAllocator.HEAP;
    private SocketUpgrader socketUpgrader;

    private Builder() {}

    public Builder readBufferSize(final int value) {
      readBufferSize = value;
      return this;
    }

    public Builder waterMarks(final WriteBufferWaterMarks value) {
      waterMarks = value;
      return this;
    }

    public Builder readIdleTimeout(final Duration value) {
      readIdleTimeout = value;
      return this;
    }

    public Builder writeIdleTimeout(final Duration value) {
      writeIdleTimeout = value;
      return this;
    }

    public Builder allIdleTimeout(final Duration value) {
      allIdleTimeout = value;
      return this;
    }

    public Builder maxConnections(final int value) {
      maxConnections = value;
      return this;
    }

    public Builder tcpNoDelay(final boolean value) {
      tcpNoDelay = value;
      return this;
    }

    public Builder backlog(final int value) {
      backlog = value;
      return this;
    }

    public Builder connectTimeout(final Duration value) {
      connectTimeout = value;
      return this;
    }

    public Builder allocator(final BufferAllocator value) {
      allocator = value;
      return this;
    }

    public Builder socketUpgrader(final SocketUpgrader value) {
      socketUpgrader = value;
      return this;
    }

    public TransportConfig build() {
      return new TransportConfig(
          readBufferSize,
          waterMarks,
          readIdleTimeout,
          writeIdleTimeout,
          allIdleTimeout,
          maxConnections,
          tcpNoDelay,
          backlog,
          connectTimeout,
          allocator,
          socketUpgrader);
    }
  }
}
