// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types.stream;

public enum Capability {
  CHALLENGE;

  public static Capability valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return CHALLENGE;
      }
    }
    return null;
  }
}
