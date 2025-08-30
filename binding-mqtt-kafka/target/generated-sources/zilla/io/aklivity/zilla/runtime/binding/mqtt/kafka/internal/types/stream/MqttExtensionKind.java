// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

public enum MqttExtensionKind {
  SESSION(2),

  SUBSCRIBE(1),

  PUBLISH(0);

  private final int value;

  MqttExtensionKind(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttExtensionKind valueOf(int value) {
    switch (value) {
      case 2: {
        return SESSION;
      }
      case 1: {
        return SUBSCRIBE;
      }
      case 0: {
        return PUBLISH;
      }
    }
    return null;
  }
}
