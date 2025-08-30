// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaTransactionResult {
  ABORT,

  COMMIT;

  public static KafkaTransactionResult valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return ABORT;
      }
      case 1: {
        return COMMIT;
      }
    }
    return null;
  }
}
