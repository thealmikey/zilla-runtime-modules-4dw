// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.event;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttKafkaEventExFW extends Flyweight {
  public static final MqttKafkaEventType KIND_NON_COMPACT_SESSIONS_TOPIC = MqttKafkaEventType.NON_COMPACT_SESSIONS_TOPIC;

  private final MqttKafkaEventTypeFW mqttKafkaEventTypeRO = new MqttKafkaEventTypeFW();

  private MqttKafkaNonCompactSessionsTopicExFW nonCompactSessionsTopicRO;

  public MqttKafkaEventType kind() {
    return mqttKafkaEventTypeRO.get();
  }

  public MqttKafkaNonCompactSessionsTopicExFW nonCompactSessionsTopic() {
    if (nonCompactSessionsTopicRO == null) {
      nonCompactSessionsTopicRO = new MqttKafkaNonCompactSessionsTopicExFW();
    }
    return nonCompactSessionsTopicRO;
  }

  @Override
  public MqttKafkaEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final MqttKafkaEventTypeFW mqttKafkaEventType = mqttKafkaEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (mqttKafkaEventType == null) {
      return null;
    }
    switch (kind()) {
      case NON_COMPACT_SESSIONS_TOPIC: {
        if (nonCompactSessionsTopic().tryWrap(buffer, offset + mqttKafkaEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public MqttKafkaEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final MqttKafkaEventTypeFW mqttKafkaEventType = mqttKafkaEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case NON_COMPACT_SESSIONS_TOPIC: {
        nonCompactSessionsTopic().wrap(buffer, offset + mqttKafkaEventType.sizeof(), maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case NON_COMPACT_SESSIONS_TOPIC: {
        return nonCompactSessionsTopic().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case NON_COMPACT_SESSIONS_TOPIC: {
        return String.format("MQTT_KAFKA_EVENT_EX [nonCompactSessionsTopic=%s]", nonCompactSessionsTopic());
      }
      default: {
        return String.format("MQTT_KAFKA_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttKafkaEventExFW> {
    private final MqttKafkaEventTypeFW.Builder mqttKafkaEventTypeRW = new MqttKafkaEventTypeFW.Builder();

    private MqttKafkaNonCompactSessionsTopicExFW.Builder nonCompactSessionsTopicRW;

    public Builder() {
      super(new MqttKafkaEventExFW());
    }

    public Builder kind(MqttKafkaEventType value) {
      mqttKafkaEventTypeRW.wrap(buffer(), offset(), maxLimit());
      mqttKafkaEventTypeRW.set(value);
      limit(mqttKafkaEventTypeRW.build().limit());
      return this;
    }

    private MqttKafkaNonCompactSessionsTopicExFW.Builder nonCompactSessionsTopic() {
      if (nonCompactSessionsTopicRW == null) {
        nonCompactSessionsTopicRW = new MqttKafkaNonCompactSessionsTopicExFW.Builder();
      }
      return nonCompactSessionsTopicRW.wrap(buffer(), offset() + mqttKafkaEventTypeRW.sizeof(), maxLimit());
    }

    public Builder nonCompactSessionsTopic(
        Consumer<MqttKafkaNonCompactSessionsTopicExFW.Builder> mutator) {
      kind(KIND_NON_COMPACT_SESSIONS_TOPIC);
      MqttKafkaNonCompactSessionsTopicExFW.Builder nonCompactSessionsTopic = nonCompactSessionsTopic();
      mutator.accept(nonCompactSessionsTopic);
      limit(nonCompactSessionsTopic.build().limit());
      return this;
    }

    public Builder nonCompactSessionsTopic(MqttKafkaNonCompactSessionsTopicExFW field) {
      kind(KIND_NON_COMPACT_SESSIONS_TOPIC);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
