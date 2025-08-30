// TODO: license
package io.aklivity.zilla.runtime.model.core.internal.types.event;

public enum CoreModelEventType {
  VALIDATION_FAILED(1);

  private final int value;

  CoreModelEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static CoreModelEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return VALIDATION_FAILED;
      }
    }
    return null;
  }
}
