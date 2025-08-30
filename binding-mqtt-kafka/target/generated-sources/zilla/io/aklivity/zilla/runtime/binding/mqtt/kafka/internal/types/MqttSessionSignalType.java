// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttSessionSignalType {
  WILL(0),

  EXPIRY(1);

  private final int value;

  MqttSessionSignalType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttSessionSignalType valueOf(int value) {
    switch (value) {
      case 0: {
        return WILL;
      }
      case 1: {
        return EXPIRY;
      }
    }
    return null;
  }
}
