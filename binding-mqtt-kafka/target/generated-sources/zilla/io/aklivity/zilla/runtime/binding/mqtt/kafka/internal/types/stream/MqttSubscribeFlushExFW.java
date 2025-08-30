// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttTopicFilterFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_QOS = 0;

  private static final int FIELD_SIZE_QOS = 1;

  public static final int FIELD_OFFSET_PACKET_ID = FIELD_OFFSET_QOS + FIELD_SIZE_QOS;

  private static final int FIELD_SIZE_PACKET_ID = 2;

  public static final int FIELD_OFFSET_STATE = FIELD_OFFSET_PACKET_ID + FIELD_SIZE_PACKET_ID;

  private static final int FIELD_SIZE_STATE = 1;

  public static final int FIELD_OFFSET_FILTERS = FIELD_OFFSET_STATE + FIELD_SIZE_STATE;

  private final Array32FW<MqttTopicFilterFW> filtersRO = new Array32FW<MqttTopicFilterFW>(new MqttTopicFilterFW());

  public int qos() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_QOS) & 0xFF);
  }

  public int packetId() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_PACKET_ID) & 0xFFFF);
  }

  public int state() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_STATE) & 0xFF);
  }

  public Array32FW<MqttTopicFilterFW> filters() {
    return filtersRO;
  }

  @Override
  public MqttSubscribeFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    filtersRO.wrap(buffer, offset + FIELD_OFFSET_FILTERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribeFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, offset + FIELD_OFFSET_FILTERS, maxLimit)) {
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
    return String.format("MQTT_SUBSCRIBE_FLUSH_EX [qos=%d, packetId=%d, state=%d, filters=%s]", qos(), packetId(), state(), filters());
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeFlushExFW> {
    private static final int INDEX_QOS = 0;

    public static final int DEFAULT_QOS = 0;

    private static final int INDEX_PACKET_ID = 1;

    public static final int DEFAULT_PACKET_ID = 0;

    private static final int INDEX_STATE = 2;

    public static final int DEFAULT_STATE = 0;

    private static final int INDEX_FILTERS = 3;

    private static final int FIELD_COUNT = 4;

    private final Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> filtersRW = new Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>(new MqttTopicFilterFW.Builder(), new MqttTopicFilterFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribeFlushExFW());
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

    public Builder packetId(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"packetId\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"packetId\"", value));
      }
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet == INDEX_PACKET_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PACKET_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_PACKET_ID;
      limit(newLimit);
      return this;
    }

    public Builder state(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"state\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"state\"", value));
      }
      if (lastFieldSet < INDEX_PACKET_ID) {
        packetId(DEFAULT_PACKET_ID);
      }
      assert lastFieldSet == INDEX_STATE - 1;
      int newLimit = limit() + FIELD_SIZE_STATE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_STATE;
      limit(newLimit);
      return this;
    }

    public Builder filters(
        Consumer<Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>> mutator) {
      if (lastFieldSet < INDEX_STATE) {
        state(DEFAULT_STATE);
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<MqttTopicFilterFW> field) {
      if (lastFieldSet < INDEX_STATE) {
        state(DEFAULT_STATE);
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
      if (lastFieldSet < INDEX_STATE) {
        state(DEFAULT_STATE);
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
    public Builder set(MqttSubscribeFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribeFlushExFW build() {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
