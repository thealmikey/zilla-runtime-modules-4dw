// TODO: license
package io.aklivity.zilla.runtime.model.json.internal.types.event;

public enum JsonModelEventType {
  VALIDATION_FAILED(1);

  private final int value;

  JsonModelEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static JsonModelEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return VALIDATION_FAILED;
      }
    }
    return null;
  }
}
