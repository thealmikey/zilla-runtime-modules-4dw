// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaCapabilities {
  PRODUCE_ONLY(1),

  FETCH_ONLY(2),

  PRODUCE_AND_FETCH(3);

  private final int value;

  KafkaCapabilities(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaCapabilities valueOf(int value) {
    switch (value) {
      case 1: {
        return PRODUCE_ONLY;
      }
      case 2: {
        return FETCH_ONLY;
      }
      case 3: {
        return PRODUCE_AND_FETCH;
      }
    }
    return null;
  }
}
