// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.IntUnaryOperator;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeOffsetMetadataV2FW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 2;

  public static final int FIELD_OFFSET_PACKET_IDS = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private static final int FIELD_SIZE_PACKET_IDS = 2;

  private int limitPacketIds;

  private IntPrimitiveIterator iteratorPacketIds;

  public short length() {
    return buffer().getShort(offset() + FIELD_OFFSET_LENGTH);
  }

  public PrimitiveIterator.OfInt packetIds() {
    if (iteratorPacketIds != null) {
      iteratorPacketIds.index = 0;
    }
    return iteratorPacketIds;
  }

  @Override
  public MqttSubscribeOffsetMetadataV2FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final int offsetPacketIds = offset + FIELD_OFFSET_PACKET_IDS;
    iteratorPacketIds = length() == -1 ? null :
        new IntPrimitiveIterator("packetIds", offsetPacketIds, FIELD_SIZE_PACKET_IDS, (int) length(), o -> (int)(buffer().getShort(o)));
    limitPacketIds = length() == -1 ? offsetPacketIds : offsetPacketIds + FIELD_SIZE_PACKET_IDS * (int) length();
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribeOffsetMetadataV2FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    final int offsetPacketIds = offset + FIELD_OFFSET_PACKET_IDS;
    iteratorPacketIds = length() == -1 ? null :
        new IntPrimitiveIterator("packetIds", offsetPacketIds, FIELD_SIZE_PACKET_IDS, (int) length(), o -> (int)(buffer().getShort(o)));
    limitPacketIds = length() == -1 ? offsetPacketIds : offsetPacketIds + FIELD_SIZE_PACKET_IDS * (int) length();
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return limitPacketIds;
  }

  @Override
  public String toString() {
    return String.format("MQTT_SUBSCRIBE_OFFSET_METADATA_V2 [length=%d, packetIds=%s]", length(), packetIds());
  }

  private final class IntPrimitiveIterator implements PrimitiveIterator.OfInt {
    private final String fieldName;

    private final int offset;

    private final int fieldSize;

    private final int count;

    private final IntUnaryOperator accessor;

    private int index;

    IntPrimitiveIterator(String fieldName, int offset, int fieldSize, int count,
        IntUnaryOperator accessor) {
      this.fieldName = fieldName;
      this.offset = offset;
      this.fieldSize = fieldSize;
      this.count = count;
      this.accessor = accessor;
    }

    @Override
    public boolean hasNext() {
      return index < count;
    }

    @Override
    public int nextInt() {
      if (!hasNext()) {
        throw new NoSuchElementException(fieldName + ": " + index);
      }
      return accessor.applyAsInt(offset + fieldSize * index++);
    }

    @Override
    public String toString() {
      StringBuffer result = new StringBuffer().append("[");
      boolean first = true;
      while(hasNext()) {
        if (!first) {
          result.append(", ");
        }
        result.append(nextInt());
        first = false;
      }
      result.append("]");
      return result.toString();
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeOffsetMetadataV2FW> {
    public static final short DEFAULT_LENGTH = 0;

    private static final int INDEX_PACKET_IDS = 0;

    public static final PrimitiveIterator.OfInt DEFAULT_PACKET_IDS = null;

    private static final int FIELD_COUNT = 1;

    private int dynamicOffsetLength;

    private int dynamicOffsetPacketIds;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribeOffsetMetadataV2FW());
    }

    private Builder length(short value) {
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    public Builder packetIds(PrimitiveIterator.OfInt values) {
      assert lastFieldSet <= INDEX_PACKET_IDS;
      if (dynamicOffsetLength == -1) {
        length(DEFAULT_LENGTH);
      }
      if (values == null || !values.hasNext()) {
        int limit = limit();
        limit(dynamicOffsetLength);
        length(values == null ? (short) -1 : 0);
        limit(limit);
        assert lastFieldSet == INDEX_PACKET_IDS - 1;
        lastFieldSet = INDEX_PACKET_IDS;
      } else {
        while (values.hasNext()) {
          int value = values.nextInt();
          appendPacketIds((short)value);
        }
      }
      return this;
    }

    public Builder appendPacketIds(short value) {
      assert lastFieldSet <= INDEX_PACKET_IDS;
      if (lastFieldSet < INDEX_PACKET_IDS) {
        if (dynamicOffsetLength == -1) {
          length(DEFAULT_LENGTH);
        }
        assert lastFieldSet == INDEX_PACKET_IDS - 1;
        dynamicOffsetPacketIds = limit();
        lastFieldSet = INDEX_PACKET_IDS;
      }
      int newLimit = limit() + FIELD_SIZE_PACKET_IDS;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_PACKET_IDS;
      limit(dynamicOffsetLength);
      int newSize = (newLimit - dynamicOffsetPacketIds) / FIELD_SIZE_PACKET_IDS;
      length((short) newSize);
      limit(newLimit);
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetLength = -1;
      dynamicOffsetPacketIds = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
      dynamicOffsetPacketIds = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(MqttSubscribeOffsetMetadataV2FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribeOffsetMetadataV2FW build() {
      if (lastFieldSet < INDEX_PACKET_IDS) {
        packetIds(DEFAULT_PACKET_IDS);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
