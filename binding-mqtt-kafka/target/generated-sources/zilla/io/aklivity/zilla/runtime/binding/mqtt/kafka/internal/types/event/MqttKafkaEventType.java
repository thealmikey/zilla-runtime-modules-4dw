// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.event;

public enum MqttKafkaEventType {
  NON_COMPACT_SESSIONS_TOPIC(1);

  private final int value;

  MqttKafkaEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttKafkaEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return NON_COMPACT_SESSIONS_TOPIC;
      }
    }
    return null;
  }
}
