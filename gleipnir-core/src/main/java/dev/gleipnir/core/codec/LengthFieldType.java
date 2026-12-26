package dev.gleipnir.core.codec;

/** Encoding of a length prefix. */
public enum LengthFieldType {
  /** Unsigned 8-bit. */
  BYTE,
  /** Unsigned 16-bit, big-endian. */
  SHORT,
  /** Unsigned 32-bit, big-endian. */
  INT,
  /** Signed 64-bit, big-endian; negative values are invalid. */
  LONG,
  /** Unsigned LEB128 variable-length integer of up to 5 bytes. */
  VARINT
}
