// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaConditionType {
  KEY(0),

  HEADER(1),

  NOT(2),

  HEADERS(3);

  private final int value;

  KafkaConditionType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaConditionType valueOf(int value) {
    switch (value) {
      case 0: {
        return KEY;
      }
      case 1: {
        return HEADER;
      }
      case 2: {
        return NOT;
      }
      case 3: {
        return HEADERS;
      }
    }
    return null;
  }
}
