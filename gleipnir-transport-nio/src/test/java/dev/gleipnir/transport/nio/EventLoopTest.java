package dev.gleipnir.transport.nio;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.channel.Cancellable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EventLoopTest {

  private EventLoop loop;

  @BeforeEach
  void startLoop() {
    loop = new EventLoop("test-loop");
    loop.start();
  }

  @AfterEach
  void stopLoop() throws InterruptedException {
    loop.shutdown();
    assertThat(loop.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void tasks_run_in_submission_order_on_the_loop_thread() throws Exception {
    final List<Integer> order = Collections.synchronizedList(new ArrayList<>());
    final List<Boolean> onLoop = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch done = new CountDownLatch(100);

    for (int i = 0; i < 100; i++) {
      final int id = i;
      loop.execute(
          () -> {
            order.add(id);
            onLoop.add(loop.inExecutor());
            done.countDown();
          });
    }

    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(order).isSorted().hasSize(100);
    assertThat(onLoop).containsOnly(true);
    assertThat(loop.inExecutor()).isFalse();
  }

  @Test
  void a_sleeping_loop_is_woken_by_a_task_from_another_thread() throws Exception {
    Thread.sleep(100);
    final CountDownLatch ran = new CountDownLatch(1);

    loop.execute(ran::countDown);

    assertThat(ran.await(2, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void scheduled_tasks_fire_after_their_delay_in_deadline_order() throws Exception {
    final List<String> order = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch done = new CountDownLatch(3);
    final long start = System.nanoTime();

    loop.schedule(() -> record(order, "c", done), 150, TimeUnit.MILLISECONDS);
    loop.schedule(() -> record(order, "a", done), 30, TimeUnit.MILLISECONDS);
    loop.schedule(() -> record(order, "b", done), 90, TimeUnit.MILLISECONDS);

    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(order).containsExactly("a", "b", "c");
    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
        .isGreaterThanOrEqualTo(140);
  }

  @Test
  void cancelled_scheduled_tasks_never_run() throws Exception {
    final AtomicBoolean ran = new AtomicBoolean();

    final Cancellable handle = loop.schedule(() -> ran.set(true), 50, TimeUnit.MILLISECONDS);
    handle.cancel();
    Thread.sleep(200);

    assertThat(ran).isFalse();
  }

  @Test
  void a_failing_task_does_not_stop_the_loop() throws Exception {
    final CountDownLatch ran = new CountDownLatch(1);

    loop.execute(
        () -> {
          throw new IllegalStateException("boom");
        });
    loop.execute(ran::countDown);

    assertThat(ran.await(2, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void read_buffer_is_limited_to_the_requested_size() {
    assertThat(loop.readBuffer(100).remaining()).isEqualTo(100);
    assertThat(loop.readBuffer(1 << 30).remaining()).isEqualTo(64 * 1024);
  }

  private static void record(
      final List<String> order, final String name, final CountDownLatch done) {
    order.add(name);
    done.countDown();
  }
}
