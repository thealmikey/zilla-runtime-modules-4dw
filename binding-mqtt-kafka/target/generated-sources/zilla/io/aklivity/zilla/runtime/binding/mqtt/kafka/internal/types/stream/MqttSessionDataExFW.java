// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSessionDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_DEFERRED = 0;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_KIND = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  private final MqttSessionDataKindFW kindRO = new MqttSessionDataKindFW();

  public int deferred() {
    return buffer().getInt(offset() + FIELD_OFFSET_DEFERRED);
  }

  public MqttSessionDataKindFW kind() {
    return kindRO;
  }

  @Override
  public MqttSessionDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    kindRO.wrap(buffer, offset + FIELD_OFFSET_KIND, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSessionDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == kindRO.tryWrap(buffer, offset + FIELD_OFFSET_KIND, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return kindRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_SESSION_DATA_EX [deferred=%d, kind=%s]", deferred(), kind());
  }

  public static final class Builder extends Flyweight.Builder<MqttSessionDataExFW> {
    private static final int INDEX_DEFERRED = 0;

    public static final int DEFAULT_DEFERRED = 0;

    private static final int INDEX_KIND = 1;

    private static final int FIELD_COUNT = 2;

    private final MqttSessionDataKindFW.Builder kindRW = new MqttSessionDataKindFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSessionDataExFW());
    }

    public Builder deferred(int value) {
      assert lastFieldSet == INDEX_DEFERRED - 1;
      int newLimit = limit() + FIELD_SIZE_DEFERRED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DEFERRED;
      limit(newLimit);
      return this;
    }

    public Builder kind(Consumer<MqttSessionDataKindFW.Builder> mutator) {
      if (lastFieldSet < INDEX_DEFERRED) {
        deferred(DEFAULT_DEFERRED);
      }
      assert lastFieldSet == INDEX_KIND - 1;
      MqttSessionDataKindFW.Builder kindRW = this.kindRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(kindRW);
      limit(kindRW.build().limit());
      lastFieldSet = INDEX_KIND;
      return this;
    }

    public Builder kind(MqttSessionDataKindFW field) {
      if (lastFieldSet < INDEX_DEFERRED) {
        deferred(DEFAULT_DEFERRED);
      }
      assert lastFieldSet == INDEX_KIND - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KIND;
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
    public Builder set(MqttSessionDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSessionDataExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
