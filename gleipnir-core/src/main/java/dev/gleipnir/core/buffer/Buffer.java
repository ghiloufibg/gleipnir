package dev.gleipnir.core.buffer;

import dev.gleipnir.core.GleipnirBufferException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.Charset;

/**
 * A byte buffer with separate read and write indices, growth on demand and zero-copy slices.
 *
 * <p>Multi-byte values are big-endian. Heap buffers (the default) are managed by the garbage
 * collector and need no release. Pooled buffers are reference counted: the creator owns one
 * reference and must call {@link #release()} exactly once per reference.
 *
 * <p>A buffer is owned by one connection and is not thread-safe.
 */
public final class Buffer {

  private static final ValueLayout.OfByte BYTE = ValueLayout.JAVA_BYTE;
  private static final ValueLayout.OfShort SHORT =
      ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final ValueLayout.OfInt INT =
      ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final ValueLayout.OfLong LONG =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

  private MemorySegment segment;
  private final int maxCapacity;
  private final RefCount refCount;
  private int readerIndex;
  private int writerIndex;

  Buffer(final MemorySegment segment, final int maxCapacity, final RefCount refCount) {
    this.segment = segment;
    this.maxCapacity = maxCapacity;
    this.refCount = refCount;
  }

  /** Creates an empty growable heap buffer. */
  public static Buffer heap(final int initialCapacity) {
    return heap(initialCapacity, MAX_ARRAY_SIZE);
  }

  /** Creates an empty heap buffer that grows on demand up to {@code maxCapacity}. */
  public static Buffer heap(final int initialCapacity, final int maxCapacity) {
    if (initialCapacity < 0 || maxCapacity < initialCapacity) {
      throw new GleipnirBufferException(
          "invalid capacity: initial=" + initialCapacity + " max=" + maxCapacity);
    }
    return new Buffer(MemorySegment.ofArray(new byte[initialCapacity]), maxCapacity, null);
  }

  /** Wraps the array without copying. The whole array is readable; the buffer cannot grow. */
  public static Buffer wrap(final byte[] array) {
    final Buffer buffer = new Buffer(MemorySegment.ofArray(array), array.length, null);
    buffer.writerIndex = array.length;
    return buffer;
  }

  /** Copies the array into a new readable heap buffer. */
  public static Buffer copyOf(final byte[] array) {
    return wrap(array.clone());
  }

  public int readerIndex() {
    return readerIndex;
  }

  public int writerIndex() {
    return writerIndex;
  }

  public Buffer readerIndex(final int index) {
    if (index < 0 || index > writerIndex) {
      throw new GleipnirBufferException("readerIndex " + index + " out of range 0.." + writerIndex);
    }
    readerIndex = index;
    return this;
  }

  public Buffer writerIndex(final int index) {
    if (index < readerIndex || index > capacity()) {
      throw new GleipnirBufferException(
          "writerIndex " + index + " out of range " + readerIndex + ".." + capacity());
    }
    writerIndex = index;
    return this;
  }

  public int capacity() {
    return (int) segment.byteSize();
  }

  public int maxCapacity() {
    return maxCapacity;
  }

  public int readableBytes() {
    return writerIndex - readerIndex;
  }

  public int writableBytes() {
    return capacity() - writerIndex;
  }

  public boolean isReadable() {
    return writerIndex > readerIndex;
  }

  public Buffer clear() {
    readerIndex = 0;
    writerIndex = 0;
    return this;
  }

  public Buffer skipBytes(final int length) {
    requireReadable(length);
    readerIndex += length;
    return this;
  }

  /** Moves the readable bytes to the start of the buffer, reclaiming the space already read. */
  public Buffer discardReadBytes() {
    ensureAccessible();
    if (readerIndex == 0) {
      return this;
    }
    final int readable = readableBytes();
    MemorySegment.copy(segment, readerIndex, segment, 0, readable);
    readerIndex = 0;
    writerIndex = readable;
    return this;
  }

  public byte getByte(final int index) {
    checkIndex(index, 1);
    return segment.get(BYTE, index);
  }

  public int getUnsignedByte(final int index) {
    return getByte(index) & 0xFF;
  }

  public short getShort(final int index) {
    checkIndex(index, 2);
    return segment.get(SHORT, index);
  }

  public int getInt(final int index) {
    checkIndex(index, 4);
    return segment.get(INT, index);
  }

  public long getLong(final int index) {
    checkIndex(index, 8);
    return segment.get(LONG, index);
  }

  public Buffer setByte(final int index, final int value) {
    checkIndex(index, 1);
    segment.set(BYTE, index, (byte) value);
    return this;
  }

  public Buffer setInt(final int index, final int value) {
    checkIndex(index, 4);
    segment.set(INT, index, value);
    return this;
  }

  public byte readByte() {
    requireReadable(1);
    return segment.get(BYTE, readerIndex++);
  }

  public int readUnsignedByte() {
    return readByte() & 0xFF;
  }

  public short readShort() {
    requireReadable(2);
    final short value = segment.get(SHORT, readerIndex);
    readerIndex += 2;
    return value;
  }

  public int readUnsignedShort() {
    return readShort() & 0xFFFF;
  }

  public int readInt() {
    requireReadable(4);
    final int value = segment.get(INT, readerIndex);
    readerIndex += 4;
    return value;
  }

  public long readUnsignedInt() {
    return readInt() & 0xFFFFFFFFL;
  }

  public long readLong() {
    requireReadable(8);
    final long value = segment.get(LONG, readerIndex);
    readerIndex += 8;
    return value;
  }

  /** Reads an unsigned LEB128 variable-length integer of at most 5 bytes. */
  public int readVarInt() {
    int result = 0;
    for (int shift = 0; shift < 35; shift += 7) {
      final byte b = readByte();
      result |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return result;
      }
    }
    throw new GleipnirBufferException("variable-length int longer than 5 bytes");
  }

  /** Reads an unsigned LEB128 variable-length integer of at most 10 bytes. */
  public long readVarLong() {
    long result = 0;
    for (int shift = 0; shift < 70; shift += 7) {
      final byte b = readByte();
      result |= (long) (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return result;
      }
    }
    throw new GleipnirBufferException("variable-length long longer than 10 bytes");
  }

  public Buffer readBytes(final byte[] destination) {
    return readBytes(destination, 0, destination.length);
  }

  public Buffer readBytes(final byte[] destination, final int offset, final int length) {
    requireReadable(length);
    MemorySegment.copy(segment, BYTE, readerIndex, destination, offset, length);
    readerIndex += length;
    return this;
  }

  public byte[] readBytes(final int length) {
    final byte[] bytes = new byte[length];
    readBytes(bytes, 0, length);
    return bytes;
  }

  /** Reads {@code length} bytes as a zero-copy view; see {@link #slice(int, int)}. */
  public Buffer readSlice(final int length) {
    requireReadable(length);
    final Buffer slice = slice(readerIndex, length);
    readerIndex += length;
    return slice;
  }

  public String readString(final int length, final Charset charset) {
    return new String(readBytes(length), charset);
  }

  public Buffer writeByte(final int value) {
    ensureWritable(1);
    segment.set(BYTE, writerIndex++, (byte) value);
    return this;
  }

  public Buffer writeShort(final int value) {
    ensureWritable(2);
    segment.set(SHORT, writerIndex, (short) value);
    writerIndex += 2;
    return this;
  }

  public Buffer writeInt(final int value) {
    ensureWritable(4);
    segment.set(INT, writerIndex, value);
    writerIndex += 4;
    return this;
  }

  public Buffer writeLong(final long value) {
    ensureWritable(8);
    segment.set(LONG, writerIndex, value);
    writerIndex += 8;
    return this;
  }

  /** Writes {@code value}, interpreted as unsigned, as a LEB128 variable-length integer. */
  public Buffer writeVarInt(final int value) {
    int remaining = value;
    while ((remaining & ~0x7F) != 0) {
      writeByte((remaining & 0x7F) | 0x80);
      remaining >>>= 7;
    }
    return writeByte(remaining);
  }

  /** Writes {@code value}, interpreted as unsigned, as a LEB128 variable-length integer. */
  public Buffer writeVarLong(final long value) {
    long remaining = value;
    while ((remaining & ~0x7FL) != 0) {
      writeByte((int) ((remaining & 0x7F) | 0x80));
      remaining >>>= 7;
    }
    return writeByte((int) remaining);
  }

  public Buffer writeBytes(final byte[] source) {
    return writeBytes(source, 0, source.length);
  }

  public Buffer writeBytes(final byte[] source, final int offset, final int length) {
    ensureWritable(length);
    MemorySegment.copy(source, offset, segment, BYTE, writerIndex, length);
    writerIndex += length;
    return this;
  }

  /** Moves all readable bytes of {@code source} into this buffer. */
  public Buffer writeBytes(final Buffer source) {
    final int length = source.readableBytes();
    ensureWritable(length);
    MemorySegment.copy(source.segment, source.readerIndex, segment, writerIndex, length);
    source.readerIndex += length;
    writerIndex += length;
    return this;
  }

  /** Copies the remaining bytes of a NIO buffer into this buffer, consuming them. */
  public Buffer writeBytes(final ByteBuffer source) {
    final int length = source.remaining();
    ensureWritable(length);
    writableNioBuffer().put(source);
    writerIndex += length;
    return this;
  }

  /** Writes the string and returns the number of bytes written. */
  public int writeString(final CharSequence value, final Charset charset) {
    final byte[] bytes = value.toString().getBytes(charset);
    writeBytes(bytes);
    return bytes.length;
  }

  /**
   * Finds the first occurrence of {@code needle} in the readable bytes.
   *
   * @return the absolute index of the match, or -1
   */
  public int indexOf(final byte[] needle) {
    ensureAccessible();
    final int last = writerIndex - needle.length;
    for (int i = readerIndex; i <= last; i++) {
      int j = 0;
      while (j < needle.length && segment.get(BYTE, i + j) == needle[j]) {
        j++;
      }
      if (j == needle.length) {
        return i;
      }
    }
    return -1;
  }

  /** Makes sure {@code length} more bytes can be written, growing the buffer if allowed. */
  public Buffer ensureWritable(final int length) {
    ensureAccessible();
    if (length < 0) {
      throw new GleipnirBufferException("negative length " + length);
    }
    final long required = (long) writerIndex + length;
    if (required <= capacity()) {
      return this;
    }
    if (required > maxCapacity) {
      throw new GleipnirBufferException(
          "cannot write " + length + " bytes: would exceed max capacity " + maxCapacity);
    }
    final long doubled = Math.max(64L, (long) capacity() * 2);
    final int newCapacity = (int) Math.min(Math.max(doubled, required), maxCapacity);
    final MemorySegment grown = MemorySegment.ofArray(new byte[newCapacity]);
    MemorySegment.copy(segment, 0, grown, 0, writerIndex);
    segment = grown;
    return this;
  }

  /**
   * A view of {@code length} bytes at {@code index} sharing memory and reference count with this
   * buffer, without retaining it. Valid only while this buffer is; do not grow this buffer after
   * slicing it.
   */
  public Buffer slice(final int index, final int length) {
    checkIndex(index, length);
    final Buffer view = new Buffer(segment.asSlice(index, length), length, refCount);
    view.writerIndex = length;
    return view;
  }

  /** A view of the readable bytes; see {@link #slice(int, int)}. */
  public Buffer slice() {
    return slice(readerIndex, readableBytes());
  }

  /** Like {@link #slice()} but retains this buffer; the slice must be released too. */
  public Buffer retainedSlice() {
    final Buffer view = slice();
    retain();
    return view;
  }

  /** An independent heap copy of the readable bytes. */
  public Buffer copy() {
    return copyOf(toByteArray());
  }

  public byte[] toByteArray() {
    ensureAccessible();
    final byte[] bytes = new byte[readableBytes()];
    MemorySegment.copy(segment, BYTE, readerIndex, bytes, 0, bytes.length);
    return bytes;
  }

  public String toString(final Charset charset) {
    return new String(toByteArray(), charset);
  }

  /** A NIO view of the readable bytes. Advance the buffer with {@link #skipBytes(int)}. */
  public ByteBuffer readableNioBuffer() {
    ensureAccessible();
    return segment.asSlice(readerIndex, readableBytes()).asByteBuffer();
  }

  /** A NIO view of the writable bytes. Advance the buffer with {@link #advanceWriter(int)}. */
  public ByteBuffer writableNioBuffer() {
    ensureAccessible();
    return segment.asSlice(writerIndex, writableBytes()).asByteBuffer();
  }

  /** Marks {@code length} bytes written through {@link #writableNioBuffer()} as readable. */
  public Buffer advanceWriter(final int length) {
    if (length < 0 || length > writableBytes()) {
      throw new GleipnirBufferException("cannot advance writer by " + length);
    }
    writerIndex += length;
    return this;
  }

  public boolean isPooled() {
    return refCount != null;
  }

  /** The current reference count; always 1 for unpooled buffers. */
  public int refCount() {
    return refCount == null ? 1 : refCount.get();
  }

  public Buffer retain() {
    if (refCount != null) {
      refCount.retain();
    }
    return this;
  }

  /**
   * Drops one reference. A no-op for heap buffers.
   *
   * @return true if this call freed the buffer
   * @throws GleipnirBufferException if the buffer was already fully released
   */
  public boolean release() {
    return refCount != null && refCount.release();
  }

  @Override
  public String toString() {
    return "Buffer(readerIndex="
        + readerIndex
        + ", writerIndex="
        + writerIndex
        + ", capacity="
        + capacity()
        + (isPooled() ? ", refCount=" + refCount() : "")
        + ")";
  }

  private void ensureAccessible() {
    if (refCount != null && refCount.get() <= 0) {
      throw new GleipnirBufferException("buffer used after release");
    }
  }

  private void checkIndex(final int index, final int length) {
    ensureAccessible();
    if (index < 0 || length < 0 || (long) index + length > capacity()) {
      throw new GleipnirBufferException(
          "index " + index + " length " + length + " exceeds capacity " + capacity());
    }
  }

  private void requireReadable(final int length) {
    ensureAccessible();
    if (length < 0 || length > readableBytes()) {
      throw new GleipnirBufferException(
          "requested " + length + " bytes but only " + readableBytes() + " are readable");
    }
  }
}
