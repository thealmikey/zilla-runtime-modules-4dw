// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaValueMatchType {
  VALUE(0),

  SKIP(1);

  private final int value;

  KafkaValueMatchType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaValueMatchType valueOf(int value) {
    switch (value) {
      case 0: {
        return VALUE;
      }
      case 1: {
        return SKIP;
      }
    }
    return null;
  }
}
