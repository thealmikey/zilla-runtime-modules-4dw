// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPubcompV5FW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE_AND_FLAGS = 0;

  private static final int FIELD_SIZE_TYPE_AND_FLAGS = 1;

  public static final int FIELD_OFFSET_REMAINING_LENGTH = FIELD_OFFSET_TYPE_AND_FLAGS + FIELD_SIZE_TYPE_AND_FLAGS;

  public static final int FIELD_OFFSET_PACKET_ID = 0;

  private static final int FIELD_SIZE_PACKET_ID = 2;

  public static final int FIELD_OFFSET_REASON_CODE = FIELD_OFFSET_PACKET_ID + FIELD_SIZE_PACKET_ID;

  private static final int FIELD_SIZE_REASON_CODE = 1;

  private final Varuint32FW remainingLengthRO = new Varuint32FW();

  public int typeAndFlags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE_AND_FLAGS) & 0xFF);
  }

  public int remainingLength() {
    return remainingLengthRO.value();
  }

  public int packetId() {
    return (int)(buffer().getShort(remainingLengthRO.limit() + FIELD_OFFSET_PACKET_ID, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public int reasonCode() {
    return (int)(buffer().getByte(remainingLengthRO.limit() + FIELD_OFFSET_REASON_CODE) & 0xFF);
  }

  @Override
  public MqttPubcompV5FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    remainingLengthRO.wrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttPubcompV5FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == remainingLengthRO.tryWrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return remainingLengthRO.limit() + FIELD_OFFSET_REASON_CODE + FIELD_SIZE_REASON_CODE;
  }

  @Override
  public String toString() {
    return String.format("MQTT_PUBCOMP_V5 [typeAndFlags=%d, remainingLength=%s, packetId=%d, reasonCode=%d]", typeAndFlags(), remainingLength(), packetId(), reasonCode());
  }

  public static final class Builder extends Flyweight.Builder<MqttPubcompV5FW> {
    private static final int INDEX_TYPE_AND_FLAGS = 0;

    private static final int INDEX_REMAINING_LENGTH = 1;

    private static final int INDEX_PACKET_ID = 2;

    private static final int INDEX_REASON_CODE = 3;

    public static final int DEFAULT_REASON_CODE = 0;

    private static final int FIELD_COUNT = 4;

    private final Varuint32FW.Builder remainingLengthRW = new Varuint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttPubcompV5FW());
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

    public Builder reasonCode(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"reasonCode\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"reasonCode\"", value));
      }
      assert lastFieldSet == INDEX_REASON_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_REASON_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_REASON_CODE;
      limit(newLimit);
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
    public Builder set(MqttPubcompV5FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttPubcompV5FW build() {
      if (lastFieldSet < INDEX_REASON_CODE) {
        reasonCode(DEFAULT_REASON_CODE);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
