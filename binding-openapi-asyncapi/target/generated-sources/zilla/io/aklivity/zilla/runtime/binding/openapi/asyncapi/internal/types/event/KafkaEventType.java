// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

public enum KafkaEventType {
  AUTHORIZATION_FAILED(1),

  API_VERSION_REJECTED(2),

  CLUSTER_AUTHORIZATION_FAILED(3);

  private final int value;

  KafkaEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return AUTHORIZATION_FAILED;
      }
      case 2: {
        return API_VERSION_REJECTED;
      }
      case 3: {
        return CLUSTER_AUTHORIZATION_FAILED;
      }
    }
    return null;
  }
}
