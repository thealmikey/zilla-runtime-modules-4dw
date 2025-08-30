// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttConnackV5FW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE_AND_FLAGS = 0;

  private static final int FIELD_SIZE_TYPE_AND_FLAGS = 1;

  public static final int FIELD_OFFSET_REMAINING_LENGTH = FIELD_OFFSET_TYPE_AND_FLAGS + FIELD_SIZE_TYPE_AND_FLAGS;

  public static final int FIELD_OFFSET_FLAGS = 0;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_REASON_CODE = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_REASON_CODE = 1;

  public static final int FIELD_OFFSET_PROPERTIES = FIELD_OFFSET_REASON_CODE + FIELD_SIZE_REASON_CODE;

  private final Varuint32FW remainingLengthRO = new Varuint32FW();

  private final MqttPropertiesFW propertiesRO = new MqttPropertiesFW();

  public int typeAndFlags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE_AND_FLAGS) & 0xFF);
  }

  public int remainingLength() {
    return remainingLengthRO.value();
  }

  public int flags() {
    return (int)(buffer().getByte(remainingLengthRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int reasonCode() {
    return (int)(buffer().getByte(remainingLengthRO.limit() + FIELD_OFFSET_REASON_CODE) & 0xFF);
  }

  public MqttPropertiesFW properties() {
    return propertiesRO;
  }

  @Override
  public MqttConnackV5FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    remainingLengthRO.wrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit);
    propertiesRO.wrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttConnackV5FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == remainingLengthRO.tryWrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit)) {
      return null;
    }
    if (null == propertiesRO.tryWrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return propertiesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_CONNACK_V5 [typeAndFlags=%d, remainingLength=%s, flags=%d, reasonCode=%d, properties=%s]", typeAndFlags(), remainingLength(), flags(), reasonCode(), properties());
  }

  public static final class Builder extends Flyweight.Builder<MqttConnackV5FW> {
    private static final int INDEX_TYPE_AND_FLAGS = 0;

    private static final int INDEX_REMAINING_LENGTH = 1;

    private static final int INDEX_FLAGS = 2;

    private static final int INDEX_REASON_CODE = 3;

    private static final int INDEX_PROPERTIES = 4;

    private static final int FIELD_COUNT = 5;

    private final Varuint32FW.Builder remainingLengthRW = new Varuint32FW.Builder();

    private final MqttPropertiesFW.Builder propertiesRW = new MqttPropertiesFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttConnackV5FW());
    }

    public Builder typeAndFlags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"typeAndFlags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"typeAndFlags\"", value));
      }
      assert lastFieldSet == INDEX_TYPE_AND_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_AND_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_TYPE_AND_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder remainingLength(int value) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(int value, int padding) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value, padding);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(Varuint32FW field) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder flags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flags\"", value));
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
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

    public Builder properties(Consumer<MqttPropertiesFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      MqttPropertiesFW.Builder propertiesRW = this.propertiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(propertiesRW);
      limit(propertiesRW.build().limit());
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder properties(MqttPropertiesFW field) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROPERTIES;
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
    public Builder set(MqttConnackV5FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttConnackV5FW build() {
      if (lastFieldSet < INDEX_PROPERTIES) {
        properties(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
