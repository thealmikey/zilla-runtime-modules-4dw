// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

public enum MqttServerCapabilities {
  RETAIN(0),

  WILDCARD(1),

  SUBSCRIPTION_IDS(2),

  SHARED_SUBSCRIPTIONS(3),

  REDIRECT(4);

  private final int value;

  MqttServerCapabilities(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttServerCapabilities valueOf(int value) {
    switch (value) {
      case 0: {
        return RETAIN;
      }
      case 1: {
        return WILDCARD;
      }
      case 2: {
        return SUBSCRIPTION_IDS;
      }
      case 3: {
        return SHARED_SUBSCRIPTIONS;
      }
      case 4: {
        return REDIRECT;
      }
    }
    return null;
  }
}
