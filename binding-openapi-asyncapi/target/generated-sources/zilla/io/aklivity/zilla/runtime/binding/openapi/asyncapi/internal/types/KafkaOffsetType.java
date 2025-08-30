// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaOffsetType {
  LIVE((byte) -1),

  HISTORICAL((byte) -2);

  private final byte value;

  KafkaOffsetType(byte value) {
    this.value = value;
  }

  public byte value() {
    return value;
  }

  public static KafkaOffsetType valueOf(byte value) {
    switch (value) {
      case -1: {
        return LIVE;
      }
      case -2: {
        return HISTORICAL;
      }
    }
    return null;
  }
}
