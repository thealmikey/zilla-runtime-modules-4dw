// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttPayloadFormat {
  BINARY,

  TEXT,

  NONE;

  public static MqttPayloadFormat valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return BINARY;
      }
      case 1: {
        return TEXT;
      }
      case 2: {
        return NONE;
      }
    }
    return null;
  }
}
