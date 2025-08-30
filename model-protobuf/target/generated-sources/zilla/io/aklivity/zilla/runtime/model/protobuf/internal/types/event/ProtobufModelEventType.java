// TODO: license
package io.aklivity.zilla.runtime.model.protobuf.internal.types.event;

public enum ProtobufModelEventType {
  VALIDATION_FAILED(1);

  private final int value;

  ProtobufModelEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ProtobufModelEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return VALIDATION_FAILED;
      }
    }
    return null;
  }
}
