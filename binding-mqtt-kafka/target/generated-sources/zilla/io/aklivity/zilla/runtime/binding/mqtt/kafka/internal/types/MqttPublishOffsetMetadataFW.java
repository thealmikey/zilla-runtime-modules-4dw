// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.IntUnaryOperator;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPublishOffsetMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_VERSION = 0;

  private static final int FIELD_SIZE_VERSION = 1;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_VERSION + FIELD_SIZE_VERSION;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public static final int FIELD_OFFSET_LENGTH = FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;

  private static final int FIELD_SIZE_LENGTH = 1;

  public static final int FIELD_OFFSET_PACKET_IDS = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private static final int FIELD_SIZE_PACKET_IDS = 2;

  private int limitPacketIds;

  private IntPrimitiveIterator iteratorPacketIds;

  public int version() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_VERSION) & 0xFF);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH);
  }

  public byte length() {
    return buffer().getByte(offset() + FIELD_OFFSET_LENGTH);
  }

  public PrimitiveIterator.OfInt packetIds() {
    if (iteratorPacketIds != null) {
      iteratorPacketIds.index = 0;
    }
    return iteratorPacketIds;
  }

  @Override
  public MqttPublishOffsetMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final int offsetPacketIds = offset + FIELD_OFFSET_PACKET_IDS;
    iteratorPacketIds = length() == -1 ? null :
        new IntPrimitiveIterator("packetIds", offsetPacketIds, FIELD_SIZE_PACKET_IDS, (int) length(), o -> (int)(buffer().getShort(o)));
    limitPacketIds = length() == -1 ? offsetPacketIds : offsetPacketIds + FIELD_SIZE_PACKET_IDS * (int) length();
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttPublishOffsetMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return String.format("MQTT_PUBLISH_OFFSET_METADATA [version=%d, producerId=%d, producerEpoch=%d, length=%d, packetIds=%s]", version(), producerId(), producerEpoch(), length(), packetIds());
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

  public static final class Builder extends Flyweight.Builder<MqttPublishOffsetMetadataFW> {
    private static final int INDEX_VERSION = 0;

    public static final int DEFAULT_VERSION = 1;

    private static final int INDEX_PRODUCER_ID = 1;

    public static final long DEFAULT_PRODUCER_ID = 0;

    private static final int INDEX_PRODUCER_EPOCH = 2;

    public static final short DEFAULT_PRODUCER_EPOCH = 0;

    public static final byte DEFAULT_LENGTH = 0;

    private static final int INDEX_PACKET_IDS = 3;

    public static final PrimitiveIterator.OfInt DEFAULT_PACKET_IDS = null;

    private static final int FIELD_COUNT = 4;

    private int dynamicOffsetLength;

    private int dynamicOffsetPacketIds;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttPublishOffsetMetadataFW());
    }

    public Builder version(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"version\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"version\"", value));
      }
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_VERSION;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_VERSION) {
        version(DEFAULT_VERSION);
      }
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      if (lastFieldSet < INDEX_PRODUCER_ID) {
        producerId(DEFAULT_PRODUCER_ID);
      }
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
      limit(newLimit);
      return this;
    }

    private Builder length(byte value) {
      if (lastFieldSet < INDEX_PRODUCER_EPOCH) {
        producerEpoch(DEFAULT_PRODUCER_EPOCH);
      }
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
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
        length(values == null ? (byte) -1 : 0);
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
      length((byte) newSize);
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
    public Builder set(MqttPublishOffsetMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttPublishOffsetMetadataFW build() {
      if (lastFieldSet < INDEX_PACKET_IDS) {
        packetIds(DEFAULT_PACKET_IDS);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
