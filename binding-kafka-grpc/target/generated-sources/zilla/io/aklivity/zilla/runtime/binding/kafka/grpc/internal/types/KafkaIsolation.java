// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types;

public enum KafkaIsolation {
  READ_UNCOMMITTED,

  READ_COMMITTED;

  public static KafkaIsolation valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return READ_UNCOMMITTED;
      }
      case 1: {
        return READ_COMMITTED;
      }
    }
    return null;
  }
}
