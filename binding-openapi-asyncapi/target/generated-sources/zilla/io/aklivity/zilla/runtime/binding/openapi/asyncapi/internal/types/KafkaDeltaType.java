// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaDeltaType {
  NONE,

  JSON_PATCH;

  public static KafkaDeltaType valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return NONE;
      }
      case 1: {
        return JSON_PATCH;
      }
    }
    return null;
  }
}
