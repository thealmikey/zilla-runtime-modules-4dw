// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

public enum ControlRecordKeyType {
  ABORT,

  COMMIT;

  public static ControlRecordKeyType valueOf(int ordinal) {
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
