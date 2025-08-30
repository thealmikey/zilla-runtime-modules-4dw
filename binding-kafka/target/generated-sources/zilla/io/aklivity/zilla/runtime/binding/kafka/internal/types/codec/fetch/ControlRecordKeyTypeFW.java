// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ControlRecordKeyTypeFW extends Flyweight {
  private static final int FIELD_OFFSET_VALUE = 0;

  private static final int FIELD_SIZE_VALUE = BitUtil.SIZE_OF_BYTE;

  @Override
  public int limit() {
    return offset() + FIELD_SIZE_VALUE;
  }

  public ControlRecordKeyType get() {
    return ControlRecordKeyType.valueOf(buffer().getByte(offset() + FIELD_OFFSET_VALUE));
  }

  @Override
  public ControlRecordKeyTypeFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null || limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public ControlRecordKeyTypeFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return maxLimit() == offset() ? "null" : get().toString();
  }

  public static final class Builder extends Flyweight.Builder<ControlRecordKeyTypeFW> {
    private boolean valueSet;

    public Builder() {
      super(new ControlRecordKeyTypeFW());
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }

    public Builder set(ControlRecordKeyTypeFW value) {
      int newLimit = offset() + value.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(offset(), value.buffer(), value.offset(), value.sizeof());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    public Builder set(ControlRecordKeyType value) {
      MutableDirectBuffer buffer = buffer();
      int offset = offset();
      int newLimit = offset + FIELD_SIZE_VALUE;
      checkLimit(newLimit, maxLimit());
      buffer.putByte(offset, (byte) value.ordinal());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public ControlRecordKeyTypeFW build() {
      if (!valueSet) {
        throw new IllegalStateException("ControlRecordKeyType not set");
      }
      return super.build();
    }
  }
}
