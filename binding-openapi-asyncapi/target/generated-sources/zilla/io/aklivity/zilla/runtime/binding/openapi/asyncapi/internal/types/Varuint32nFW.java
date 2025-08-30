// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class Varuint32nFW extends Flyweight {
  private int size;

  @Override
  public int limit() {
    return offset() + size;
  }

  public int value() {
    final DirectBuffer buffer = buffer();
    final int offset = offset();
    final int limit = limit();
    int value = 0;
    int progress = offset;
    if (progress < limit) {
      int shift = 0;
      int bits;
      do {
        bits = buffer.getByte(progress);
        value |= (bits & 0x7F) << shift;
        shift += 7;
        progress++;
      } while (progress < limit && (bits & 0x80) != 0);
    }
    return value - 1;
  }

  @Override
  public Varuint32nFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit) || maxLimit - offset < 1) {
      return null;
    }
    size = length0();
    if (size < 0 || unpadded(size) > 5 || limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public Varuint32nFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(offset + 1, maxLimit);
    size = length0();
    if (size < 0 || unpadded(size) > 5) {
      throw new IllegalArgumentException(String.format("varuint32 value at offset %d exceeds 32 bits", offset));
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return Integer.toString(value());
  }

  private int length0() {
    final DirectBuffer buffer = buffer();
    final int offset = offset();
    final int maxPos = maxLimit();
    int index = 0;
    while (index + offset < maxPos && (buffer.getByte(index + offset) & 0x80) != 0) {
      index++;
    }
    int size = 1 + index;
    return size;
  }

  private int unpadded(int size) {
    final DirectBuffer buffer = buffer();
    final int offset = offset();
    final int maxPos = maxLimit();
    int index = size - 1;
    while (index + offset > offset && index + offset < maxPos && (buffer.getByte(index + offset) & 0x7f) == 0) {
      index--;
    }
    int unpadded = 1 + index;
    return unpadded;
  }

  public static final class Builder extends Flyweight.Builder<Varuint32nFW> {
    private boolean valueSet;

    public Builder() {
      super(new Varuint32nFW());
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      checkLimit(offset + 1, maxLimit);
      super.wrap(buffer, offset, maxLimit);
      this.valueSet = false;
      return this;
    }

    public Builder set(int nvalue) {
      if (nvalue < -1 || nvalue > 0x0FFFFFFF) {
        throw new IllegalArgumentException(String.format("Input value %d out of range", nvalue));
      }
      final MutableDirectBuffer buffer = buffer();
      int value = nvalue + 1;
      int progress = offset();
      do {
        int bits = value & 0x7F;
        value >>= 7;
        if (value != 0) {
          bits |= 0x80;
        }
        buffer.putByte(progress++, (byte) (bits & 0xFF));
      } while (value > 0);
      int newLimit = progress;
      checkLimit(newLimit, maxLimit());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    public Builder set(int nvalue, int padding) {
      if (nvalue < -1 || nvalue > 0x0FFFFFFF) {
        throw new IllegalArgumentException(String.format("Input value %d out of range", nvalue));
      }
      final MutableDirectBuffer buffer = buffer();
      int value = nvalue + 1;
      int progress = offset();
      do {
        int bits = value & 0x7F;
        value >>= 7;
        if (value != 0 || padding > 0) {
          bits |= 0x80;
        }
        buffer.putByte(progress++, (byte) (bits & 0xFF));
      } while (value > 0 || padding-- > 0);
      int newLimit = progress;
      checkLimit(newLimit, maxLimit());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public Varuint32nFW build() {
      if (!valueSet) {
        throw new IllegalArgumentException("value not set");
      }
      return super.build();
    }
  }
}
