package dev.gleipnir.core.buffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.GleipnirBufferException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class BufferTest {

  @Test
  void writes_and_reads_primitives_big_endian() {
    final Buffer buffer = Buffer.heap(4);
    buffer.writeByte(0x7F).writeShort(0x1234).writeInt(0xCAFEBABE).writeLong(Long.MIN_VALUE);

    assertThat(buffer.getByte(1)).isEqualTo((byte) 0x12);
    assertThat(buffer.readByte()).isEqualTo((byte) 0x7F);
    assertThat(buffer.readUnsignedShort()).isEqualTo(0x1234);
    assertThat(buffer.readUnsignedInt()).isEqualTo(0xCAFEBABEL);
    assertThat(buffer.readLong()).isEqualTo(Long.MIN_VALUE);
    assertThat(buffer.isReadable()).isFalse();
  }

  @Test
  void grows_on_demand_up_to_max_capacity() {
    final Buffer buffer = Buffer.heap(2, 8);
    buffer.writeInt(1).writeInt(2);

    assertThat(buffer.capacity()).isEqualTo(8);
    assertThatThrownBy(() -> buffer.writeByte(0))
        .isInstanceOf(GleipnirBufferException.class)
        .hasMessageContaining("max capacity");
  }

  @Test
  void reading_past_the_end_fails() {
    final Buffer buffer = Buffer.copyOf(new byte[] {1, 2});

    assertThatThrownBy(buffer::readInt)
        .isInstanceOf(GleipnirBufferException.class)
        .hasMessageContaining("only 2");
  }

  @Test
  void invalid_indices_are_rejected() {
    final Buffer buffer = Buffer.heap(4);

    assertThatThrownBy(() -> buffer.readerIndex(1)).isInstanceOf(GleipnirBufferException.class);
    assertThatThrownBy(() -> buffer.writerIndex(5)).isInstanceOf(GleipnirBufferException.class);
    assertThatThrownBy(() -> buffer.getInt(2)).isInstanceOf(GleipnirBufferException.class);
    assertThatThrownBy(() -> Buffer.heap(8, 4)).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void varints_round_trip_including_extremes() {
    final Buffer buffer = Buffer.heap(16);
    final int[] ints = {0, 1, 127, 128, 300, Integer.MAX_VALUE, -1};
    final long[] longs = {0L, 1L << 35, Long.MAX_VALUE, -1L};
    for (final int value : ints) {
      buffer.writeVarInt(value);
    }
    for (final long value : longs) {
      buffer.writeVarLong(value);
    }

    for (final int value : ints) {
      assertThat(buffer.readVarInt()).isEqualTo(value);
    }
    for (final long value : longs) {
      assertThat(buffer.readVarLong()).isEqualTo(value);
    }
  }

  @Test
  void overlong_varint_is_rejected() {
    final Buffer buffer = Buffer.copyOf(new byte[] {-1, -1, -1, -1, -1, -1});

    assertThatThrownBy(buffer::readVarInt).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void incomplete_varint_is_rejected() {
    final Buffer buffer = Buffer.copyOf(new byte[] {-1});

    assertThatThrownBy(buffer::readVarInt).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void strings_round_trip_with_charset() {
    final Buffer buffer = Buffer.heap(8);
    final int length = buffer.writeString("héllo", StandardCharsets.UTF_8);

    assertThat(length).isEqualTo(6);
    assertThat(buffer.readString(length, StandardCharsets.UTF_8)).isEqualTo("héllo");
  }

  @Test
  void slice_shares_memory_without_copying() {
    final Buffer buffer = Buffer.copyOf(new byte[] {1, 2, 3, 4});
    final Buffer slice = buffer.slice(1, 2);

    buffer.setByte(1, 9);

    assertThat(slice.readableBytes()).isEqualTo(2);
    assertThat(slice.readByte()).isEqualTo((byte) 9);
    assertThat(buffer.readerIndex()).isZero();
  }

  @Test
  void read_slice_advances_reader_and_copy_is_independent() {
    final Buffer buffer = Buffer.copyOf(new byte[] {1, 2, 3, 4});
    final Buffer copy = buffer.copy();

    final Buffer slice = buffer.readSlice(3);
    buffer.setByte(0, 7);

    assertThat(slice.toByteArray()).containsExactly(7, 2, 3);
    assertThat(copy.toByteArray()).containsExactly(1, 2, 3, 4);
    assertThat(buffer.readableBytes()).isEqualTo(1);
  }

  @Test
  void discard_read_bytes_compacts() {
    final Buffer buffer = Buffer.copyOf(new byte[] {1, 2, 3, 4});
    buffer.skipBytes(3);

    buffer.discardReadBytes();

    assertThat(buffer.readerIndex()).isZero();
    assertThat(buffer.toByteArray()).containsExactly(4);
  }

  @Test
  void index_of_finds_multi_byte_needles() {
    final Buffer buffer = Buffer.copyOf("ab\r\ncd\r\n".getBytes(StandardCharsets.US_ASCII));
    buffer.skipBytes(3);

    assertThat(buffer.indexOf("\r\n".getBytes(StandardCharsets.US_ASCII))).isEqualTo(7 - 1);
    assertThat(buffer.indexOf("zz".getBytes(StandardCharsets.US_ASCII))).isEqualTo(-1);
  }

  @Test
  void write_buffer_moves_the_readable_bytes() {
    final Buffer source = Buffer.copyOf(new byte[] {1, 2, 3});
    final Buffer target = Buffer.heap(1);

    target.writeBytes(source);

    assertThat(source.isReadable()).isFalse();
    assertThat(target.toByteArray()).containsExactly(1, 2, 3);
  }

  @Test
  void nio_views_expose_readable_and_writable_regions() {
    final Buffer buffer = Buffer.heap(8);
    buffer.writableNioBuffer().put(new byte[] {5, 6, 7});
    buffer.advanceWriter(3);

    assertThat(buffer.readableNioBuffer().remaining()).isEqualTo(3);
    assertThat(buffer.readByte()).isEqualTo((byte) 5);
    assertThatThrownBy(() -> buffer.advanceWriter(100)).isInstanceOf(GleipnirBufferException.class);
  }

  @Test
  void heap_buffers_ignore_reference_counting() {
    final Buffer buffer = Buffer.heap(4);

    assertThat(buffer.isPooled()).isFalse();
    assertThat(buffer.release()).isFalse();
    assertThat(buffer.retain().refCount()).isEqualTo(1);
  }
}
