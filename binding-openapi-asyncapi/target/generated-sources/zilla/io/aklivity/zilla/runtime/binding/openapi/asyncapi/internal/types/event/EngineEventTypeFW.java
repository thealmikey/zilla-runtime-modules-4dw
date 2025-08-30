// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class EngineEventTypeFW extends Flyweight {
  private static final int FIELD_OFFSET_VALUE = 0;

  private static final int FIELD_SIZE_VALUE = BitUtil.SIZE_OF_BYTE;

  @Override
  public int limit() {
    return offset() + FIELD_SIZE_VALUE;
  }

  public EngineEventType get() {
    return EngineEventType.valueOf(buffer().getByte(offset() + FIELD_OFFSET_VALUE) & 0xFF);
  }

  @Override
  public EngineEventTypeFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null || limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public EngineEventTypeFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return maxLimit() == offset() ? "null" : get().toString();
  }

  public static final class Builder extends Flyweight.Builder<EngineEventTypeFW> {
    private boolean valueSet;

    public Builder() {
      super(new EngineEventTypeFW());
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }

    public Builder set(EngineEventTypeFW value) {
      int newLimit = offset() + value.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(offset(), value.buffer(), value.offset(), value.sizeof());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    public Builder set(EngineEventType value) {
      MutableDirectBuffer buffer = buffer();
      int offset = offset();
      int newLimit = offset + FIELD_SIZE_VALUE;
      checkLimit(newLimit, maxLimit());
      buffer.putByte(offset, (byte) (value.value() & 0xFF));
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public EngineEventTypeFW build() {
      if (!valueSet) {
        throw new IllegalStateException("EngineEventType not set");
      }
      return super.build();
    }
  }
}
