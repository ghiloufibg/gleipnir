package dev.gleipnir.core.buffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirBufferException;
import dev.gleipnir.core.buffer.PooledBufferAllocator.LeakReport;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PooledBufferAllocatorTest {

  private PooledBufferAllocator allocator;

  @BeforeEach
  void createAllocator() {
    allocator = new PooledBufferAllocator();
  }

  @AfterEach
  void closeAllocator() {
    allocator.close();
  }

  @Test
  void pooled_buffers_behave_like_heap_buffers() {
    final Buffer buffer = allocator.buffer(100);
    buffer
        .writeInt(7)
        .writeVarInt(300)
        .writeString("pooled", java.nio.charset.StandardCharsets.UTF_8);

    assertThat(buffer.isPooled()).isTrue();
    assertThat(buffer.readInt()).isEqualTo(7);
    assertThat(buffer.readVarInt()).isEqualTo(300);
    assertThat(buffer.readString(6, java.nio.charset.StandardCharsets.UTF_8)).isEqualTo("pooled");
    assertThat(buffer.release()).isTrue();
  }

  @Test
  void capacity_is_the_size_class_that_fits_the_request() {
    final Buffer small = allocator.buffer(10);
    final Buffer medium = allocator.buffer(257);
    final Buffer large = allocator.buffer(60_000);
    final Buffer huge = allocator.buffer(200_000);

    assertThat(small.capacity()).isEqualTo(256);
    assertThat(medium.capacity()).isEqualTo(1024);
    assertThat(large.capacity()).isEqualTo(64 * 1024);
    assertThat(huge.capacity()).isEqualTo(200_000);
    for (final Buffer buffer : List.of(small, medium, large, huge)) {
      buffer.release();
    }
    assertThat(allocator.outstandingBuffers()).isZero();
  }

  @Test
  void writing_past_the_fixed_capacity_fails() {
    final Buffer buffer = allocator.buffer(10);

    assertThatThrownBy(() -> buffer.writeBytes(new byte[257]))
        .isInstanceOf(GleipnirBufferException.class)
        .hasMessageContaining("max capacity");
    buffer.release();
  }

  @Test
  void released_chunks_are_reused_and_cleared() {
    final Buffer first = allocator.buffer(100);
    first.writeBytes(new byte[] {1, 2, 3});
    first.release();
    assertThat(allocator.cachedChunks()).isEqualTo(1);

    final Buffer second = allocator.buffer(100);

    assertThat(allocator.cachedChunks()).isZero();
    assertThat(second.getByte(0)).isZero();
    second.release();
    assertThat(allocator.totalAllocations()).isEqualTo(2);
  }

  @Test
  void cache_size_is_bounded() {
    try (PooledBufferAllocator small = new PooledBufferAllocator(false, 2)) {
      final Buffer[] buffers = new Buffer[5];
      for (int i = 0; i < buffers.length; i++) {
        buffers[i] = small.buffer(10);
      }
      for (final Buffer buffer : buffers) {
        buffer.release();
      }

      assertThat(small.cachedChunks()).isEqualTo(2);
    }
  }

  @Test
  void releasing_twice_fails() {
    final Buffer buffer = allocator.buffer(10);
    buffer.release();

    assertThatThrownBy(buffer::release)
        .isInstanceOf(GleipnirBufferException.class)
        .hasMessageContaining("more times");
  }

  @Test
  void using_a_released_buffer_fails() {
    final Buffer buffer = allocator.buffer(10);
    buffer.writeInt(1);
    buffer.release();

    assertThatThrownBy(buffer::readInt)
        .isInstanceOf(GleipnirBufferException.class)
        .hasMessageContaining("after release");
    assertThatThrownBy(() -> buffer.writeByte(1)).isInstanceOf(GleipnirBufferException.class);
    assertThatThrownBy(buffer::retain).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void retain_delays_the_release() {
    final Buffer buffer = allocator.buffer(10);
    buffer.writeInt(5);
    buffer.retain();

    assertThat(buffer.refCount()).isEqualTo(2);
    assertThat(buffer.release()).isFalse();
    assertThat(buffer.readInt()).isEqualTo(5);
    assertThat(buffer.release()).isTrue();
    assertThat(allocator.outstandingBuffers()).isZero();
  }

  @Test
  void slices_share_the_reference_count() {
    final Buffer buffer = allocator.buffer(10);
    buffer.writeInt(9).writeInt(10);

    final Buffer slice = buffer.retainedSlice();
    assertThat(buffer.refCount()).isEqualTo(2);
    buffer.release();

    assertThat(slice.readInt()).isEqualTo(9);
    assertThat(slice.release()).isTrue();
    assertThatThrownBy(slice::readInt).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void unreleased_buffers_are_reported_with_their_allocation_site() throws Exception {
    final List<LeakReport> reports = new CopyOnWriteArrayList<>();
    allocator.onLeak(reports::add);

    allocateAndForget();
    for (int i = 0; i < 100 && reports.isEmpty(); i++) {
      System.gc();
      Thread.sleep(50);
    }

    assertThat(reports).hasSize(1);
    assertThat(reports.getFirst().capacity()).isEqualTo(1024);
    assertThat(reports.getFirst().allocationSite().getStackTrace())
        .anyMatch(frame -> frame.getMethodName().equals("allocateAndForget"));
    assertThat(allocator.leakedBuffers()).isEqualTo(1);
    assertThat(allocator.outstandingBuffers()).isZero();
  }

  @Test
  void released_buffers_are_never_reported_as_leaks() throws Exception {
    final List<LeakReport> reports = new CopyOnWriteArrayList<>();
    allocator.onLeak(reports::add);

    for (int i = 0; i < 1000; i++) {
      allocator.buffer(500).release();
    }
    for (int i = 0; i < 10; i++) {
      System.gc();
      Thread.sleep(20);
    }

    assertThat(reports).isEmpty();
    assertThat(allocator.leakedBuffers()).isZero();
  }

  private void allocateAndForget() {
    allocator.buffer(1000).writeInt(1);
  }

  @Test
  void buffers_can_be_released_from_another_thread() throws Exception {
    final Buffer buffer = allocator.buffer(10);

    final Thread thread = new Thread(buffer::release);
    thread.start();
    thread.join();

    assertThat(allocator.outstandingBuffers()).isZero();
  }
}
