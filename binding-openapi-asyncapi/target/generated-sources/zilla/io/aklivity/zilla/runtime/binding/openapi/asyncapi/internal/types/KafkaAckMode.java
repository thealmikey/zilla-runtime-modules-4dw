// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

public enum KafkaAckMode {
  NONE((short) 0),

  LEADER_ONLY((short) 1),

  IN_SYNC_REPLICAS((short) -1);

  private final short value;

  KafkaAckMode(short value) {
    this.value = value;
  }

  public short value() {
    return value;
  }

  public static KafkaAckMode valueOf(short value) {
    switch (value) {
      case 0: {
        return NONE;
      }
      case 1: {
        return LEADER_ONLY;
      }
      case -1: {
        return IN_SYNC_REPLICAS;
      }
    }
    return null;
  }
}
