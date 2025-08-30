// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaEvaluation {
  LAZY(0),

  EAGER(1);

  private final int value;

  KafkaEvaluation(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaEvaluation valueOf(int value) {
    switch (value) {
      case 0: {
        return LAZY;
      }
      case 1: {
        return EAGER;
      }
    }
    return null;
  }
}
