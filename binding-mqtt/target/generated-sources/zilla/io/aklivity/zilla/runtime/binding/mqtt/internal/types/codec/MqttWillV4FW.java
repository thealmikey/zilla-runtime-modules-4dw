// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttWillV4FW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_PAYLOAD_SIZE = 0;

  private static final int FIELD_SIZE_PAYLOAD_SIZE = 2;

  private final String16FW topicRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW topic() {
    return topicRO;
  }

  public int payloadSize() {
    return (int)(buffer().getShort(topicRO.limit() + FIELD_OFFSET_PAYLOAD_SIZE, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  @Override
  public MqttWillV4FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttWillV4FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicRO.limit() + FIELD_OFFSET_PAYLOAD_SIZE + FIELD_SIZE_PAYLOAD_SIZE;
  }

  @Override
  public String toString() {
    return String.format("MQTT_WILL_V4 [topic=%s, payloadSize=%d]", topicRO.asString(), payloadSize());
  }

  public static final class Builder extends Flyweight.Builder<MqttWillV4FW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_PAYLOAD_SIZE = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder topicRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttWillV4FW());
    }

    private String16FW.Builder topic() {
      assert lastFieldSet == INDEX_TOPIC - 1;
      return topicRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topic(String value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(String16FW value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicRW = topic();
      topicRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder payloadSize(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"payloadSize\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"payloadSize\"", value));
      }
      assert lastFieldSet == INDEX_PAYLOAD_SIZE - 1;
      int newLimit = limit() + FIELD_SIZE_PAYLOAD_SIZE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PAYLOAD_SIZE;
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
    public Builder set(MqttWillV4FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttWillV4FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
