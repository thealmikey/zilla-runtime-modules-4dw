// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttUnsubscribePayloadFW extends Flyweight {
  public static final int FIELD_OFFSET_FILTER = 0;

  private final String16FW filterRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW filter() {
    return filterRO;
  }

  @Override
  public MqttUnsubscribePayloadFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    filterRO.wrap(buffer, offset + FIELD_OFFSET_FILTER, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttUnsubscribePayloadFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return filterRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_UNSUBSCRIBE_PAYLOAD [filter=%s]", filterRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttUnsubscribePayloadFW> {
    private static final int INDEX_FILTER = 0;

    private static final int FIELD_COUNT = 1;

    private final String16FW.Builder filterRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttUnsubscribePayloadFW());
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
    public Builder set(MqttUnsubscribePayloadFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttUnsubscribePayloadFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
