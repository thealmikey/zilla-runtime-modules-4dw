// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.event;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttEventExFW extends Flyweight {
  public static final MqttEventType KIND_CLIENT_CONNECTED = MqttEventType.CLIENT_CONNECTED;

  private final MqttEventTypeFW mqttEventTypeRO = new MqttEventTypeFW();

  private MqttClientConnectedExFW clientConnectedRO;

  public MqttEventType kind() {
    return mqttEventTypeRO.get();
  }

  public MqttClientConnectedExFW clientConnected() {
    if (clientConnectedRO == null) {
      clientConnectedRO = new MqttClientConnectedExFW();
    }
    return clientConnectedRO;
  }

  @Override
  public MqttEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final MqttEventTypeFW mqttEventType = mqttEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (mqttEventType == null) {
      return null;
    }
    switch (kind()) {
      case CLIENT_CONNECTED: {
        if (clientConnected().tryWrap(buffer, offset + mqttEventType.sizeof(), maxLimit) == null) {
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
  public MqttEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final MqttEventTypeFW mqttEventType = mqttEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case CLIENT_CONNECTED: {
        clientConnected().wrap(buffer, offset + mqttEventType.sizeof(), maxLimit);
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
      case CLIENT_CONNECTED: {
        return clientConnected().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case CLIENT_CONNECTED: {
        return String.format("MQTT_EVENT_EX [clientConnected=%s]", clientConnected());
      }
      default: {
        return String.format("MQTT_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttEventExFW> {
    private final MqttEventTypeFW.Builder mqttEventTypeRW = new MqttEventTypeFW.Builder();

    private MqttClientConnectedExFW.Builder clientConnectedRW;

    public Builder() {
      super(new MqttEventExFW());
    }

    public Builder kind(MqttEventType value) {
      mqttEventTypeRW.wrap(buffer(), offset(), maxLimit());
      mqttEventTypeRW.set(value);
      limit(mqttEventTypeRW.build().limit());
      return this;
    }

    private MqttClientConnectedExFW.Builder clientConnected() {
      if (clientConnectedRW == null) {
        clientConnectedRW = new MqttClientConnectedExFW.Builder();
      }
      return clientConnectedRW.wrap(buffer(), offset() + mqttEventTypeRW.sizeof(), maxLimit());
    }

    public Builder clientConnected(Consumer<MqttClientConnectedExFW.Builder> mutator) {
      kind(KIND_CLIENT_CONNECTED);
      MqttClientConnectedExFW.Builder clientConnected = clientConnected();
      mutator.accept(clientConnected);
      limit(clientConnected.build().limit());
      return this;
    }

    public Builder clientConnected(MqttClientConnectedExFW field) {
      kind(KIND_CLIENT_CONNECTED);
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
