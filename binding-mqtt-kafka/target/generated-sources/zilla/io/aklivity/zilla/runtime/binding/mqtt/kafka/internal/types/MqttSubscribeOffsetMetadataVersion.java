// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

public enum MqttSubscribeOffsetMetadataVersion {
  V1(1),

  V2(2);

  private final int value;

  MqttSubscribeOffsetMetadataVersion(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static MqttSubscribeOffsetMetadataVersion valueOf(int value) {
    switch (value) {
      case 1: {
        return V1;
      }
      case 2: {
        return V2;
      }
    }
    return null;
  }
}
