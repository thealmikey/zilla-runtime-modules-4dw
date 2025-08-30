// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribePayloadFW extends Flyweight {
  public static final int FIELD_OFFSET_FILTER = 0;

  public static final int FIELD_OFFSET_OPTIONS = 0;

  private static final int FIELD_SIZE_OPTIONS = 1;

  private final String16FW filterRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW filter() {
    return filterRO;
  }

  public int options() {
    return (int)(buffer().getByte(filterRO.limit() + FIELD_OFFSET_OPTIONS) & 0xFF);
  }

  @Override
  public MqttSubscribePayloadFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    filterRO.wrap(buffer, offset + FIELD_OFFSET_FILTER, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribePayloadFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == filterRO.tryWrap(buffer, offset + FIELD_OFFSET_FILTER, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return filterRO.limit() + FIELD_OFFSET_OPTIONS + FIELD_SIZE_OPTIONS;
  }

  @Override
  public String toString() {
    return String.format("MQTT_SUBSCRIBE_PAYLOAD [filter=%s, options=%d]", filterRO.asString(), options());
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribePayloadFW> {
    private static final int INDEX_FILTER = 0;

    private static final int INDEX_OPTIONS = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder filterRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribePayloadFW());
    }

    private String16FW.Builder filter() {
      assert lastFieldSet == INDEX_FILTER - 1;
      return filterRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder filter(String value) {
      String16FW.Builder filterRW = filter();
      filterRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_FILTER;
      limit(filterRW.build().limit());
      return this;
    }

    public Builder filter(String16FW value) {
      String16FW.Builder filterRW = filter();
      filterRW.set(value);
      lastFieldSet = INDEX_FILTER;
      limit(filterRW.build().limit());
      return this;
    }

    public Builder filter(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder filterRW = filter();
      filterRW.set(buffer, offset, length);
      lastFieldSet = INDEX_FILTER;
      limit(filterRW.build().limit());
      return this;
    }

    public Builder options(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"options\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"options\"", value));
      }
      assert lastFieldSet == INDEX_OPTIONS - 1;
      int newLimit = limit() + FIELD_SIZE_OPTIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_OPTIONS;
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
    public Builder set(MqttSubscribePayloadFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribePayloadFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
