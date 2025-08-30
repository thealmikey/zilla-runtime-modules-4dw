// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPublishQosV5FW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE_AND_FLAGS = 0;

  private static final int FIELD_SIZE_TYPE_AND_FLAGS = 1;

  public static final int FIELD_OFFSET_REMAINING_LENGTH = FIELD_OFFSET_TYPE_AND_FLAGS + FIELD_SIZE_TYPE_AND_FLAGS;

  public static final int FIELD_OFFSET_TOPIC_NAME = 0;

  public static final int FIELD_OFFSET_PACKET_ID = 0;

  private static final int FIELD_SIZE_PACKET_ID = 2;

  public static final int FIELD_OFFSET_PROPERTIES = FIELD_OFFSET_PACKET_ID + FIELD_SIZE_PACKET_ID;

  private final Varuint32FW remainingLengthRO = new Varuint32FW();

  private final String16FW topicNameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final MqttPropertiesFW propertiesRO = new MqttPropertiesFW();

  public int typeAndFlags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE_AND_FLAGS) & 0xFF);
  }

  public int remainingLength() {
    return remainingLengthRO.value();
  }

  public String16FW topicName() {
    return topicNameRO;
  }

  public int packetId() {
    return (int)(buffer().getShort(topicNameRO.limit() + FIELD_OFFSET_PACKET_ID, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public MqttPropertiesFW properties() {
    return propertiesRO;
  }

  @Override
  public MqttPublishQosV5FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    remainingLengthRO.wrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit);
    topicNameRO.wrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_TOPIC_NAME, maxLimit);
    propertiesRO.wrap(buffer, topicNameRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttPublishQosV5FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == remainingLengthRO.tryWrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit)) {
      return null;
    }
    if (null == topicNameRO.tryWrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_TOPIC_NAME, maxLimit)) {
      return null;
    }
    if (null == propertiesRO.tryWrap(buffer, topicNameRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return propertiesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_PUBLISH_QOS_V5 [typeAndFlags=%d, remainingLength=%s, topicName=%s, packetId=%d, properties=%s]", typeAndFlags(), remainingLength(), topicNameRO.asString(), packetId(), properties());
  }

  public static final class Builder extends Flyweight.Builder<MqttPublishQosV5FW> {
    private static final int INDEX_TYPE_AND_FLAGS = 0;

    private static final int INDEX_REMAINING_LENGTH = 1;

    private static final int INDEX_TOPIC_NAME = 2;

    private static final int INDEX_PACKET_ID = 3;

    private static final int INDEX_PROPERTIES = 4;

    private static final int FIELD_COUNT = 5;

    private final Varuint32FW.Builder remainingLengthRW = new Varuint32FW.Builder();

    private final String16FW.Builder topicNameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final MqttPropertiesFW.Builder propertiesRW = new MqttPropertiesFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttPublishQosV5FW());
    }

    public Builder typeAndFlags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"typeAndFlags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"typeAndFlags\"", value));
      }
      assert lastFieldSet == INDEX_TYPE_AND_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_AND_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_TYPE_AND_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder remainingLength(int value) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(int value, int padding) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value, padding);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(Varuint32FW field) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    private String16FW.Builder topicName() {
      assert lastFieldSet == INDEX_TOPIC_NAME - 1;
      return topicNameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topicName(String value) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder topicName(String16FW value) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(value);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder topicName(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder packetId(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"packetId\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"packetId\"", value));
      }
      assert lastFieldSet == INDEX_PACKET_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PACKET_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PACKET_ID;
      limit(newLimit);
      return this;
    }

    public Builder properties(Consumer<MqttPropertiesFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      MqttPropertiesFW.Builder propertiesRW = this.propertiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(propertiesRW);
      limit(propertiesRW.build().limit());
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder properties(MqttPropertiesFW field) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROPERTIES;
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
    public Builder set(MqttPublishQosV5FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttPublishQosV5FW build() {
      if (lastFieldSet < INDEX_PROPERTIES) {
        properties(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
