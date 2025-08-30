// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

public enum MqttOffsetStateFlags {
  COMPLETE(0),

  INCOMPLETE(1);

  private final int value;

  MqttOffsetStateFlags(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttOffsetStateFlags valueOf(int value) {
    switch (value) {
      case 0: {
        return COMPLETE;
      }
      case 1: {
        return INCOMPLETE;
      }
    }
    return null;
  }
}
