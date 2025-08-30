// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

public enum MqttSessionDataKind {
  STATE,

  WILL;

  public static MqttSessionDataKind valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return STATE;
      }
      case 1: {
        return WILL;
      }
    }
    return null;
  }
}
