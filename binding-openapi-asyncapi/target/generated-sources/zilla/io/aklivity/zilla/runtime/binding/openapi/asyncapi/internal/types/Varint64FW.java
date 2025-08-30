// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class Varint64FW extends Flyweight {
  private int size;

  @Override
  public int limit() {
    return offset() + size;
  }

  public long value() {
    long value = 0L;
    int i = 0;;
    long b;
    int pos  = offset();
    while (((b = buffer().getByte(pos++)) & 0x80L) != 0) {
      value |= (b & 0x7F) << i;
      i += 7;
      if (i > 65) {
        throw new IllegalArgumentException("varint64 value too long");
      }
    }
    long unsigned = value | (b << i);;
    long result = (((unsigned << 63) >> 63) ^ unsigned) >> 1;
    result = result ^ (unsigned & (1L << 63));
    return result;
  }

  @Override
  public Varint64FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit) || maxLimit - offset  < 1) {
      return null;
    } else if (maxLimit - offset >= 10 && (buffer.getLong(offset) & 0x80808080_80808080L) == 0x80808080_80808080L && (buffer.getByte(offset + Long.BYTES) & 0x80) == 0x80 && (buffer.getByte(offset + Long.BYTES + Byte.BYTES) & 0xfe) != 0) {
      return null;
    }
    size = length0();
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public Varint64FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(offset + 1, maxLimit);
    size = length0();
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return Long.toString(value());
  }

  private int length0() {
    int pos = offset();
    byte b = (byte) 0;
    final int maxPos = Math.min(pos + 10,  maxLimit());
    while (pos < maxPos && ((b = buffer().getByte(pos)) & 0x80L) != 0) {
      pos++;
    }
    int size = 1 + pos - offset();
    int mask = size < 10 ? 0x80 : 0xfe;
    if ((b & mask) != 0 && size >= 10) {
      throw new IllegalArgumentException(String.format("varint64 value at offset %d exceeds 64 bits", offset()));
    }
    return size;
  }

  public static final class Builder extends Flyweight.Builder<Varint64FW> {
    private boolean valueSet;

    public Builder() {
      super(new Varint64FW());
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      checkLimit(offset + 1, maxLimit);
      super.wrap(buffer, offset, maxLimit);
      this.valueSet = false;
      return this;
    }

    public Builder set(long value) {
      long zigzagged = (value << 1) ^ (value >> 63);
      int pos = offset();
      int bits = zigzagged == 0L ? 1 : 1 + Long.numberOfTrailingZeros(Long.highestOneBit(zigzagged));
      int size = bits / 7;
      if (size * 7 < bits) {
        size++;
      }
      int newLimit = pos + size;
      checkLimit(newLimit, maxLimit());
      while ((zigzagged & 0xFFFFFFFF_FFFFFF80L) != 0L) {
        buffer().putByte(pos++, (byte) ((zigzagged & 0x7FL) | 0x80L));
        zigzagged >>>= 7;
      }
      buffer().putByte(pos, (byte) (zigzagged & 0x7FL));
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public Varint64FW build() {
      if (!valueSet) {
        throw new IllegalArgumentException("value not set");
      }
      return super.build();
    }
  }
}
