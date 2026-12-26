package dev.gleipnir.transport.nio;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** A fixed set of event loops; new connections are spread over them round-robin. */
final class EventLoopGroup {

  private static final AtomicInteger GROUPS = new AtomicInteger();

  private final List<EventLoop> loops = new ArrayList<>();
  private final AtomicInteger next = new AtomicInteger();

  EventLoopGroup(final int threads) {
    final int id = GROUPS.incrementAndGet();
    for (int i = 0; i < threads; i++) {
      loops.add(new EventLoop("gleipnir-nio-" + id + "-" + i));
    }
    loops.forEach(EventLoop::start);
  }

  EventLoop next() {
    return loops.get(Math.floorMod(next.getAndIncrement(), loops.size()));
  }

  int size() {
    return loops.size();
  }

  void shutdown() {
    loops.forEach(EventLoop::shutdown);
    for (final EventLoop loop : loops) {
      try {
        loop.awaitTermination(5, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
