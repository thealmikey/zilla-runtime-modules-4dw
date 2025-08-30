// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaSkip {
  SKIP(0),

  SKIP_MANY(1);

  private final int value;

  KafkaSkip(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaSkip valueOf(int value) {
    switch (value) {
      case 0: {
        return SKIP;
      }
      case 1: {
        return SKIP_MANY;
      }
    }
    return null;
  }
}
