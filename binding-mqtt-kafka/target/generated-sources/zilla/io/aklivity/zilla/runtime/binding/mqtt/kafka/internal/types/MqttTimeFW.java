// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttTimeFW extends Flyweight {
  private static final int FIELD_OFFSET_VALUE = 0;

  private static final int FIELD_SIZE_VALUE = BitUtil.SIZE_OF_LONG;

  @Override
  public int limit() {
    return offset() + FIELD_SIZE_VALUE;
  }

  public MqttTime get() {
    return MqttTime.valueOf(buffer().getLong(offset() + FIELD_OFFSET_VALUE));
  }

  @Override
  public MqttTimeFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null || limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public MqttTimeFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return maxLimit() == offset() ? "null" : get().toString();
  }

  public static final class Builder extends Flyweight.Builder<MqttTimeFW> {
    private boolean valueSet;

    public Builder() {
      super(new MqttTimeFW());
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }

    public Builder set(MqttTimeFW value) {
      int newLimit = offset() + value.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(offset(), value.buffer(), value.offset(), value.sizeof());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    public Builder set(MqttTime value) {
      MutableDirectBuffer buffer = buffer();
      int offset = offset();
      int newLimit = offset + FIELD_SIZE_VALUE;
      checkLimit(newLimit, maxLimit());
      buffer.putLong(offset, value.value());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public MqttTimeFW build() {
      if (!valueSet) {
        throw new IllegalStateException("MqttTime not set");
      }
      return super.build();
    }
  }
}
