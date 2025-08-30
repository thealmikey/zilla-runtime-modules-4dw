// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttUserPropertyFW extends Flyweight {
  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_VALUE = 0;

  private final String16FW keyRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW valueRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW key() {
    return keyRO;
  }

  public String16FW value() {
    return valueRO;
  }

  @Override
  public MqttUserPropertyFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    keyRO.wrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit);
    valueRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttUserPropertyFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (null == valueRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE, maxLimit)) {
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
    return String.format("MQTT_USER_PROPERTY [key=%s, value=%s]", keyRO.asString(), valueRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttUserPropertyFW> {
    private static final int INDEX_KEY = 0;

    private static final int INDEX_VALUE = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder keyRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder valueRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttUserPropertyFW());
    }

    private String16FW.Builder key() {
      assert lastFieldSet == INDEX_KEY - 1;
      return keyRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder key(String value) {
      String16FW.Builder keyRW = key();
      keyRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    public Builder key(String16FW value) {
      String16FW.Builder keyRW = key();
      keyRW.set(value);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    public Builder key(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder keyRW = key();
      keyRW.set(buffer, offset, length);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    private String16FW.Builder value() {
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(String value) {
      String16FW.Builder valueRW = value();
      valueRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
      return this;
    }

    public Builder value(String16FW value) {
      String16FW.Builder valueRW = value();
      valueRW.set(value);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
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
    public Builder set(MqttUserPropertyFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttUserPropertyFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
