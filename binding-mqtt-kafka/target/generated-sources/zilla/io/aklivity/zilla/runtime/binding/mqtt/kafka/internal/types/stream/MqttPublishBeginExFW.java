// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPublishBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_FLAGS = 0;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_QOS = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_QOS = 1;

  private final String16FW clientIdRO = new String16FW();

  private final String16FW topicRO = new String16FW();

  public String16FW clientId() {
    return clientIdRO;
  }

  public String16FW topic() {
    return topicRO;
  }

  public int flags() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int qos() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_QOS) & 0xFF);
  }

  @Override
  public MqttPublishBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    clientIdRO.wrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit);
    topicRO.wrap(buffer, clientIdRO.limit() + FIELD_OFFSET_TOPIC, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttPublishBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, clientIdRO.limit() + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicRO.limit() + FIELD_OFFSET_QOS + FIELD_SIZE_QOS;
  }

  @Override
  public String toString() {
    return String.format("MQTT_PUBLISH_BEGIN_EX [clientId=%s, topic=%s, flags=%d, qos=%d]", clientIdRO.asString(), topicRO.asString(), flags(), qos());
  }

  public static final class Builder extends Flyweight.Builder<MqttPublishBeginExFW> {
    private static final int INDEX_CLIENT_ID = 0;

    private static final int INDEX_TOPIC = 1;

    private static final int INDEX_FLAGS = 2;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_QOS = 3;

    public static final int DEFAULT_QOS = 0;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder clientIdRW = new String16FW.Builder();

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttPublishBeginExFW());
    }

    private String16FW.Builder clientId() {
      assert lastFieldSet == INDEX_CLIENT_ID - 1;
      return clientIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clientId(String value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(String16FW value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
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

    public Builder qos(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"qos\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"qos\"", value));
      }
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_QOS - 1;
      int newLimit = limit() + FIELD_SIZE_QOS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_QOS;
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
    public Builder set(MqttPublishBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttPublishBeginExFW build() {
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
