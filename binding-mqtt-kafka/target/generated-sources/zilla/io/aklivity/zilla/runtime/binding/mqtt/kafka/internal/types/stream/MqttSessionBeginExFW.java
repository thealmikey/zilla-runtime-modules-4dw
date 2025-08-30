// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.IntUnaryOperator;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSessionBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_FLAGS = 0;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_EXPIRY = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_EXPIRY = 4;

  public static final int FIELD_OFFSET_SUBSCRIBE_QOS_MAX = FIELD_OFFSET_EXPIRY + FIELD_SIZE_EXPIRY;

  private static final int FIELD_SIZE_SUBSCRIBE_QOS_MAX = 2;

  public static final int FIELD_OFFSET_PUBLISH_QOS_MAX = FIELD_OFFSET_SUBSCRIBE_QOS_MAX + FIELD_SIZE_SUBSCRIBE_QOS_MAX;

  private static final int FIELD_SIZE_PUBLISH_QOS_MAX = 2;

  public static final int FIELD_OFFSET_PACKET_SIZE_MAX = FIELD_OFFSET_PUBLISH_QOS_MAX + FIELD_SIZE_PUBLISH_QOS_MAX;

  private static final int FIELD_SIZE_PACKET_SIZE_MAX = 4;

  public static final int FIELD_OFFSET_CAPABILITIES = FIELD_OFFSET_PACKET_SIZE_MAX + FIELD_SIZE_PACKET_SIZE_MAX;

  private static final int FIELD_SIZE_CAPABILITIES = 1;

  public static final int FIELD_OFFSET_CLIENT_ID = FIELD_OFFSET_CAPABILITIES + FIELD_SIZE_CAPABILITIES;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 1;

  public static final int FIELD_OFFSET_PACKET_IDS = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private static final int FIELD_SIZE_PACKET_IDS = 2;

  private final String16FW clientIdRO = new String16FW();

  private int limitPacketIds;

  private IntPrimitiveIterator iteratorPacketIds;

  public int flags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int expiry() {
    return buffer().getInt(offset() + FIELD_OFFSET_EXPIRY);
  }

  public int subscribeQosMax() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_SUBSCRIBE_QOS_MAX) & 0xFFFF);
  }

  public int publishQosMax() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_PUBLISH_QOS_MAX) & 0xFFFF);
  }

  public long packetSizeMax() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_PACKET_SIZE_MAX) & 0xFFFF_FFFFL);
  }

  public int capabilities() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_CAPABILITIES) & 0xFF);
  }

  public String16FW clientId() {
    return clientIdRO;
  }

  public byte length() {
    return buffer().getByte(clientIdRO.limit() + FIELD_OFFSET_LENGTH);
  }

  public PrimitiveIterator.OfInt packetIds() {
    if (iteratorPacketIds != null) {
      iteratorPacketIds.index = 0;
    }
    return iteratorPacketIds;
  }

  @Override
  public MqttSessionBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    clientIdRO.wrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit);
    final int offsetPacketIds = clientIdRO.limit() + FIELD_OFFSET_PACKET_IDS;
    iteratorPacketIds = length() == -1 ? null :
        new IntPrimitiveIterator("packetIds", offsetPacketIds, FIELD_SIZE_PACKET_IDS, (int) length(), o -> (int)(buffer().getShort(o)));
    limitPacketIds = length() == -1 ? offsetPacketIds : offsetPacketIds + FIELD_SIZE_PACKET_IDS * (int) length();
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSessionBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    final int offsetPacketIds = clientIdRO.limit() + FIELD_OFFSET_PACKET_IDS;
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
    return String.format("MQTT_SESSION_BEGIN_EX [flags=%d, expiry=%d, subscribeQosMax=%d, publishQosMax=%d, packetSizeMax=%d, capabilities=%d, clientId=%s, length=%d, packetIds=%s]", flags(), expiry(), subscribeQosMax(), publishQosMax(), packetSizeMax(), capabilities(), clientIdRO.asString(), length(), packetIds());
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

  public static final class Builder extends Flyweight.Builder<MqttSessionBeginExFW> {
    private static final int INDEX_FLAGS = 0;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_EXPIRY = 1;

    public static final int DEFAULT_EXPIRY = 0;

    private static final int INDEX_SUBSCRIBE_QOS_MAX = 2;

    public static final int DEFAULT_SUBSCRIBE_QOS_MAX = 0;

    private static final int INDEX_PUBLISH_QOS_MAX = 3;

    public static final int DEFAULT_PUBLISH_QOS_MAX = 0;

    private static final int INDEX_PACKET_SIZE_MAX = 4;

    public static final long DEFAULT_PACKET_SIZE_MAX = 0;

    private static final int INDEX_CAPABILITIES = 5;

    public static final int DEFAULT_CAPABILITIES = 0;

    private static final int INDEX_CLIENT_ID = 6;

    public static final byte DEFAULT_LENGTH = 0;

    private static final int INDEX_PACKET_IDS = 7;

    public static final PrimitiveIterator.OfInt DEFAULT_PACKET_IDS = null;

    private static final int FIELD_COUNT = 8;

    private final String16FW.Builder clientIdRW = new String16FW.Builder();

    private int dynamicOffsetLength;

    private int dynamicOffsetPacketIds;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSessionBeginExFW());
    }

    public Builder flags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flags\"", value));
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder expiry(int value) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_EXPIRY - 1;
      int newLimit = limit() + FIELD_SIZE_EXPIRY;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_EXPIRY;
      limit(newLimit);
      return this;
    }

    public Builder subscribeQosMax(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"subscribeQosMax\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"subscribeQosMax\"", value));
      }
      if (lastFieldSet < INDEX_EXPIRY) {
        expiry(DEFAULT_EXPIRY);
      }
      assert lastFieldSet == INDEX_SUBSCRIBE_QOS_MAX - 1;
      int newLimit = limit() + FIELD_SIZE_SUBSCRIBE_QOS_MAX;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_SUBSCRIBE_QOS_MAX;
      limit(newLimit);
      return this;
    }

    public Builder publishQosMax(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"publishQosMax\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"publishQosMax\"", value));
      }
      if (lastFieldSet < INDEX_SUBSCRIBE_QOS_MAX) {
        subscribeQosMax(DEFAULT_SUBSCRIBE_QOS_MAX);
      }
      assert lastFieldSet == INDEX_PUBLISH_QOS_MAX - 1;
      int newLimit = limit() + FIELD_SIZE_PUBLISH_QOS_MAX;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_PUBLISH_QOS_MAX;
      limit(newLimit);
      return this;
    }

    public Builder packetSizeMax(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"packetSizeMax\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"packetSizeMax\"", value));
      }
      if (lastFieldSet < INDEX_PUBLISH_QOS_MAX) {
        publishQosMax(DEFAULT_PUBLISH_QOS_MAX);
      }
      assert lastFieldSet == INDEX_PACKET_SIZE_MAX - 1;
      int newLimit = limit() + FIELD_SIZE_PACKET_SIZE_MAX;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      lastFieldSet = INDEX_PACKET_SIZE_MAX;
      limit(newLimit);
      return this;
    }

    public Builder capabilities(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"capabilities\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"capabilities\"", value));
      }
      if (lastFieldSet < INDEX_PACKET_SIZE_MAX) {
        packetSizeMax(DEFAULT_PACKET_SIZE_MAX);
      }
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      int newLimit = limit() + FIELD_SIZE_CAPABILITIES;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_CAPABILITIES;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder clientId() {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(DEFAULT_CAPABILITIES);
      }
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

    private Builder length(byte value) {
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    public Builder packetIds(PrimitiveIterator.OfInt values) {
      assert lastFieldSet >= INDEX_CLIENT_ID;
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
      assert lastFieldSet >= INDEX_CLIENT_ID;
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
    public Builder set(MqttSessionBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSessionBeginExFW build() {
      if (lastFieldSet < INDEX_PACKET_IDS) {
        packetIds(DEFAULT_PACKET_IDS);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
