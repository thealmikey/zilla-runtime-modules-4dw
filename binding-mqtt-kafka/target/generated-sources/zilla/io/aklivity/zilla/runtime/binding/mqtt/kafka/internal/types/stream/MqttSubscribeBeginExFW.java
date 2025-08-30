// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttTopicFilterFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  public static final int FIELD_OFFSET_QOS = 0;

  private static final int FIELD_SIZE_QOS = 1;

  public static final int FIELD_OFFSET_FILTERS = FIELD_OFFSET_QOS + FIELD_SIZE_QOS;

  private final String16FW clientIdRO = new String16FW();

  private final Array32FW<MqttTopicFilterFW> filtersRO = new Array32FW<MqttTopicFilterFW>(new MqttTopicFilterFW());

  public String16FW clientId() {
    return clientIdRO;
  }

  public int qos() {
    return (int)(buffer().getByte(clientIdRO.limit() + FIELD_OFFSET_QOS) & 0xFF);
  }

  public Array32FW<MqttTopicFilterFW> filters() {
    return filtersRO;
  }

  @Override
  public MqttSubscribeBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    clientIdRO.wrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit);
    filtersRO.wrap(buffer, clientIdRO.limit() + FIELD_OFFSET_FILTERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribeBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, clientIdRO.limit() + FIELD_OFFSET_FILTERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return filtersRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_SUBSCRIBE_BEGIN_EX [clientId=%s, qos=%d, filters=%s]", clientIdRO.asString(), qos(), filters());
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeBeginExFW> {
    private static final int INDEX_CLIENT_ID = 0;

    private static final int INDEX_QOS = 1;

    public static final int DEFAULT_QOS = 0;

    private static final int INDEX_FILTERS = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder clientIdRW = new String16FW.Builder();

    private final Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> filtersRW = new Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>(new MqttTopicFilterFW.Builder(), new MqttTopicFilterFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribeBeginExFW());
    }

    private String16FW.Builder clientId() {
      assert lastFieldSet == INDEX_CLIENT_ID - 1;
      return clientIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clientId(String value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(String16FW value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder qos(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"qos\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"qos\"", value));
      }
      assert lastFieldSet == INDEX_QOS - 1;
      int newLimit = limit() + FIELD_SIZE_QOS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_QOS;
      limit(newLimit);
      return this;
    }

    public Builder filters(
        Consumer<Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>> mutator) {
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<MqttTopicFilterFW> field) {
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filtersItem(Consumer<MqttTopicFilterFW.Builder> mutator) {
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet >= INDEX_FILTERS - 1;
      if (lastFieldSet < INDEX_FILTERS) {
        filtersRW.wrap(buffer(), limit(), maxLimit());
      }
      filtersRW.item(mutator);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(MqttSubscribeBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribeBeginExFW build() {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
