// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttSubscribeFlags {
  SEND_RETAINED(0),

  RETAIN_AS_PUBLISHED(1),

  NO_LOCAL(2),

  RETAIN(3);

  private final int value;

  MqttSubscribeFlags(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttSubscribeFlags valueOf(int value) {
    switch (value) {
      case 0: {
        return SEND_RETAINED;
      }
      case 1: {
        return RETAIN_AS_PUBLISHED;
      }
      case 2: {
        return NO_LOCAL;
      }
      case 3: {
        return RETAIN;
      }
    }
    return null;
  }
}
