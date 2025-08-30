// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttSessionFlags {
  CLEAN_START(1),

  WILL(2);

  private final int value;

  MqttSessionFlags(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttSessionFlags valueOf(int value) {
    switch (value) {
      case 1: {
        return CLEAN_START;
      }
      case 2: {
        return WILL;
      }
    }
    return null;
  }
}
