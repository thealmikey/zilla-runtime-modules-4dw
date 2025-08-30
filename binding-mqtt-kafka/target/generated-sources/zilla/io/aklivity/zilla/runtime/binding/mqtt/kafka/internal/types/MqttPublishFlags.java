// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttPublishFlags {
  RETAIN(0);

  private final int value;

  MqttPublishFlags(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttPublishFlags valueOf(int value) {
    switch (value) {
      case 0: {
        return RETAIN;
      }
    }
    return null;
  }
}
