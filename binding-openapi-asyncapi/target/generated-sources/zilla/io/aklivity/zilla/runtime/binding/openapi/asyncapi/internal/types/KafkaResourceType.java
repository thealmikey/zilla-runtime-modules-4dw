// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaResourceType {
  BROKER(4),

  TOPIC(2);

  private final int value;

  KafkaResourceType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaResourceType valueOf(int value) {
    switch (value) {
      case 4: {
        return BROKER;
      }
      case 2: {
        return TOPIC;
      }
    }
    return null;
  }
}
