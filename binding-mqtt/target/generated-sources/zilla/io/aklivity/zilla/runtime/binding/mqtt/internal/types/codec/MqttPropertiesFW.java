// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPropertiesFW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  public static final int FIELD_OFFSET_VALUE = 0;

  private final Varuint32FW lengthRO = new Varuint32FW();

  private final OctetsFW valueRO = new OctetsFW();

  public int length() {
    return lengthRO.value();
  }

  public OctetsFW value() {
    return valueRO;
  }

  @Override
  public MqttPropertiesFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    lengthRO.wrap(buffer, offset + FIELD_OFFSET_LENGTH, maxLimit);
    valueRO.wrap(buffer, lengthRO.limit() + FIELD_OFFSET_VALUE, lengthRO.limit() + FIELD_OFFSET_VALUE + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttPropertiesFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == lengthRO.tryWrap(buffer, offset + FIELD_OFFSET_LENGTH, maxLimit)) {
      return null;
    }
    int limit;
    limit = lengthRO.limit() + FIELD_OFFSET_VALUE + (int) length();
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, lengthRO.limit() + FIELD_OFFSET_VALUE, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_PROPERTIES [length=%s, value=%s]", length(), value());
  }

  public static final class Builder extends Flyweight.Builder<MqttPropertiesFW> {
    private static final int INDEX_LENGTH = 0;

    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_VALUE = 1;

    private static final int FIELD_COUNT = 2;

    private int dynamicValueLength;

    private int dynamicOffsetLength;

    private final Varuint32FW.Builder lengthRW = new Varuint32FW.Builder();

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttPropertiesFW());
    }

    public Builder length(int value) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      Varuint32FW.Builder lengthRW = this.lengthRW.wrap(buffer(), limit(), maxLimit());
      lengthRW.set(value);
      dynamicValueLength = value;
      limit(lengthRW.build().limit());
      lastFieldSet = INDEX_LENGTH;
      return this;
    }

    public Builder length(int value, int padding) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      Varuint32FW.Builder lengthRW = this.lengthRW.wrap(buffer(), limit(), maxLimit());
      lengthRW.set(value, padding);
      limit(lengthRW.build().limit());
      lastFieldSet = INDEX_LENGTH;
      return this;
    }

    public Builder length(Varuint32FW field) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_LENGTH;
      return this;
    }

    private OctetsFW.Builder value() {
      if (lastFieldSet < INDEX_LENGTH) {
        length(DEFAULT_LENGTH);
      }
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder valueRW = value();
      if (value == null) {
        size$ = 0;
        newLimit = limit();
      } else {
        valueRW.set(value);
        newLimit = valueRW.build().limit();
        size$ = newLimit - limit();
      }
      if (size$ != dynamicValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueLength, "length"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueLength, "length"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueLength, "length"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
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
    public Builder set(MqttPropertiesFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttPropertiesFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
