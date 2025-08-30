// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttUnsubackPayloadFW extends Flyweight {
  public static final int FIELD_OFFSET_REASON_CODE = 0;

  private static final int FIELD_SIZE_REASON_CODE = 1;

  public int reasonCode() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_REASON_CODE) & 0xFF);
  }

  @Override
  public MqttUnsubackPayloadFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttUnsubackPayloadFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_REASON_CODE + FIELD_SIZE_REASON_CODE;
  }

  @Override
  public String toString() {
    return String.format("MQTT_UNSUBACK_PAYLOAD [reasonCode=%d]", reasonCode());
  }

  public static final class Builder extends Flyweight.Builder<MqttUnsubackPayloadFW> {
    private static final int INDEX_REASON_CODE = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttUnsubackPayloadFW());
    }

    public Builder reasonCode(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"reasonCode\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"reasonCode\"", value));
      }
      assert lastFieldSet == INDEX_REASON_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_REASON_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_REASON_CODE;
      limit(newLimit);
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(MqttUnsubackPayloadFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttUnsubackPayloadFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
