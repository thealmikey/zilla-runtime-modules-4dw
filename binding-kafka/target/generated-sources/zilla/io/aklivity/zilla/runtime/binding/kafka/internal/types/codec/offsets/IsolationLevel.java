// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.offsets;

public enum IsolationLevel {
  READ_UNCOMMITTED,

  READ_COMMITTED;

  public static IsolationLevel valueOf(int ordinal) {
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
