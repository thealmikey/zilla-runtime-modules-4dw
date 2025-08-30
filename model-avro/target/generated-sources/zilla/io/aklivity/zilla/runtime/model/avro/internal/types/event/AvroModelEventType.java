// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types.event;

public enum AvroModelEventType {
  VALIDATION_FAILED(1);

  private final int value;

  AvroModelEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static AvroModelEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return VALIDATION_FAILED;
      }
    }
    return null;
  }
}
