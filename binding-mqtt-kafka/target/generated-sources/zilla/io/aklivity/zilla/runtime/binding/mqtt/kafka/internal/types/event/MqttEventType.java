// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.event;

public enum MqttEventType {
  CLIENT_CONNECTED(1);

  private final int value;

  MqttEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return CLIENT_CONNECTED;
      }
    }
    return null;
  }
}
