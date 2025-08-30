// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeOffsetMetadataFW extends Flyweight {
  public static final MqttSubscribeOffsetMetadataVersion KIND_SUBSCRIBE_METADATA_V1 = MqttSubscribeOffsetMetadataVersion.V1;

  public static final MqttSubscribeOffsetMetadataVersion KIND_SUBSCRIBE_METADATA_V2 = MqttSubscribeOffsetMetadataVersion.V2;

  private final MqttSubscribeOffsetMetadataVersionFW mqttSubscribeOffsetMetadataVersionRO = new MqttSubscribeOffsetMetadataVersionFW();

  private MqttSubscribeOffsetMetadataV1FW subscribeMetadataV1RO;

  private MqttSubscribeOffsetMetadataV2FW subscribeMetadataV2RO;

  public MqttSubscribeOffsetMetadataVersion kind() {
    return mqttSubscribeOffsetMetadataVersionRO.get();
  }

  public MqttSubscribeOffsetMetadataV1FW subscribeMetadataV1() {
    if (subscribeMetadataV1RO == null) {
      subscribeMetadataV1RO = new MqttSubscribeOffsetMetadataV1FW();
    }
    return subscribeMetadataV1RO;
  }

  public MqttSubscribeOffsetMetadataV2FW subscribeMetadataV2() {
    if (subscribeMetadataV2RO == null) {
      subscribeMetadataV2RO = new MqttSubscribeOffsetMetadataV2FW();
    }
    return subscribeMetadataV2RO;
  }

  @Override
  public MqttSubscribeOffsetMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final MqttSubscribeOffsetMetadataVersionFW mqttSubscribeOffsetMetadataVersion = mqttSubscribeOffsetMetadataVersionRO.tryWrap(buffer, offset, maxLimit);
    if (mqttSubscribeOffsetMetadataVersion == null) {
      return null;
    }
    switch (kind()) {
      case V1: {
        if (subscribeMetadataV1().tryWrap(buffer, offset + mqttSubscribeOffsetMetadataVersion.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case V2: {
        if (subscribeMetadataV2().tryWrap(buffer, offset + mqttSubscribeOffsetMetadataVersion.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public MqttSubscribeOffsetMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final MqttSubscribeOffsetMetadataVersionFW mqttSubscribeOffsetMetadataVersion = mqttSubscribeOffsetMetadataVersionRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case V1: {
        subscribeMetadataV1().wrap(buffer, offset + mqttSubscribeOffsetMetadataVersion.sizeof(), maxLimit);
        break;
      }
      case V2: {
        subscribeMetadataV2().wrap(buffer, offset + mqttSubscribeOffsetMetadataVersion.sizeof(), maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case V1: {
        return subscribeMetadataV1().limit();
      }
      case V2: {
        return subscribeMetadataV2().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case V1: {
        return String.format("MQTT_SUBSCRIBE_OFFSET_METADATA [subscribeMetadataV1=%s]", subscribeMetadataV1());
      }
      case V2: {
        return String.format("MQTT_SUBSCRIBE_OFFSET_METADATA [subscribeMetadataV2=%s]", subscribeMetadataV2());
      }
      default: {
        return String.format("MQTT_SUBSCRIBE_OFFSET_METADATA [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeOffsetMetadataFW> {
    private final MqttSubscribeOffsetMetadataVersionFW.Builder mqttSubscribeOffsetMetadataVersionRW = new MqttSubscribeOffsetMetadataVersionFW.Builder();

    private MqttSubscribeOffsetMetadataV1FW.Builder subscribeMetadataV1RW;

    private MqttSubscribeOffsetMetadataV2FW.Builder subscribeMetadataV2RW;

    public Builder() {
      super(new MqttSubscribeOffsetMetadataFW());
    }

    public Builder kind(MqttSubscribeOffsetMetadataVersion value) {
      mqttSubscribeOffsetMetadataVersionRW.wrap(buffer(), offset(), maxLimit());
      mqttSubscribeOffsetMetadataVersionRW.set(value);
      limit(mqttSubscribeOffsetMetadataVersionRW.build().limit());
      return this;
    }

    private MqttSubscribeOffsetMetadataV1FW.Builder subscribeMetadataV1() {
      if (subscribeMetadataV1RW == null) {
        subscribeMetadataV1RW = new MqttSubscribeOffsetMetadataV1FW.Builder();
      }
      return subscribeMetadataV1RW.wrap(buffer(), offset() + mqttSubscribeOffsetMetadataVersionRW.sizeof(), maxLimit());
    }

    public Builder subscribeMetadataV1(Consumer<MqttSubscribeOffsetMetadataV1FW.Builder> mutator) {
      kind(KIND_SUBSCRIBE_METADATA_V1);
      MqttSubscribeOffsetMetadataV1FW.Builder subscribeMetadataV1 = subscribeMetadataV1();
      mutator.accept(subscribeMetadataV1);
      limit(subscribeMetadataV1.build().limit());
      return this;
    }

    public Builder subscribeMetadataV1(MqttSubscribeOffsetMetadataV1FW field) {
      kind(KIND_SUBSCRIBE_METADATA_V1);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private MqttSubscribeOffsetMetadataV2FW.Builder subscribeMetadataV2() {
      if (subscribeMetadataV2RW == null) {
        subscribeMetadataV2RW = new MqttSubscribeOffsetMetadataV2FW.Builder();
      }
      return subscribeMetadataV2RW.wrap(buffer(), offset() + mqttSubscribeOffsetMetadataVersionRW.sizeof(), maxLimit());
    }

    public Builder subscribeMetadataV2(Consumer<MqttSubscribeOffsetMetadataV2FW.Builder> mutator) {
      kind(KIND_SUBSCRIBE_METADATA_V2);
      MqttSubscribeOffsetMetadataV2FW.Builder subscribeMetadataV2 = subscribeMetadataV2();
      mutator.accept(subscribeMetadataV2);
      limit(subscribeMetadataV2.build().limit());
      return this;
    }

    public Builder subscribeMetadataV2(MqttSubscribeOffsetMetadataV2FW field) {
      kind(KIND_SUBSCRIBE_METADATA_V2);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
