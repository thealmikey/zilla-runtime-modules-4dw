// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.message;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class RecordBatchFW extends Flyweight {
  public static final int FIELD_OFFSET_BASE_OFFSET = 0;

  private static final int FIELD_SIZE_BASE_OFFSET = 8;

  public static final int FIELD_OFFSET_LENGTH = FIELD_OFFSET_BASE_OFFSET + FIELD_SIZE_BASE_OFFSET;

  private static final int FIELD_SIZE_LENGTH = 4;

  public static final int FIELD_OFFSET_LEADER_EPOCH = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private static final int FIELD_SIZE_LEADER_EPOCH = 4;

  public static final int FIELD_OFFSET_MAGIC = FIELD_OFFSET_LEADER_EPOCH + FIELD_SIZE_LEADER_EPOCH;

  private static final int FIELD_SIZE_MAGIC = 1;

  public static final int FIELD_OFFSET_CRC = FIELD_OFFSET_MAGIC + FIELD_SIZE_MAGIC;

  private static final int FIELD_SIZE_CRC = 4;

  public static final int FIELD_OFFSET_ATTRIBUTES = FIELD_OFFSET_CRC + FIELD_SIZE_CRC;

  private static final int FIELD_SIZE_ATTRIBUTES = 2;

  public static final int FIELD_OFFSET_LAST_OFFSET_DELTA = FIELD_OFFSET_ATTRIBUTES + FIELD_SIZE_ATTRIBUTES;

  private static final int FIELD_SIZE_LAST_OFFSET_DELTA = 4;

  public static final int FIELD_OFFSET_FIRST_TIMESTAMP = FIELD_OFFSET_LAST_OFFSET_DELTA + FIELD_SIZE_LAST_OFFSET_DELTA;

  private static final int FIELD_SIZE_FIRST_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_MAX_TIMESTAMP = FIELD_OFFSET_FIRST_TIMESTAMP + FIELD_SIZE_FIRST_TIMESTAMP;

  private static final int FIELD_SIZE_MAX_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_MAX_TIMESTAMP + FIELD_SIZE_MAX_TIMESTAMP;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public static final int FIELD_OFFSET_BASE_SEQUENCE = FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;

  private static final int FIELD_SIZE_BASE_SEQUENCE = 4;

  public static final int FIELD_OFFSET_RECORD_COUNT = FIELD_OFFSET_BASE_SEQUENCE + FIELD_SIZE_BASE_SEQUENCE;

  private static final int FIELD_SIZE_RECORD_COUNT = 4;

  public long baseOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_BASE_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public int length() {
    return buffer().getInt(offset() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN);
  }

  public int leaderEpoch() {
    return buffer().getInt(offset() + FIELD_OFFSET_LEADER_EPOCH, ByteOrder.BIG_ENDIAN);
  }

  public byte magic() {
    return buffer().getByte(offset() + FIELD_OFFSET_MAGIC);
  }

  public int crc() {
    return buffer().getInt(offset() + FIELD_OFFSET_CRC, ByteOrder.BIG_ENDIAN);
  }

  public short attributes() {
    return buffer().getShort(offset() + FIELD_OFFSET_ATTRIBUTES, ByteOrder.BIG_ENDIAN);
  }

  public int lastOffsetDelta() {
    return buffer().getInt(offset() + FIELD_OFFSET_LAST_OFFSET_DELTA, ByteOrder.BIG_ENDIAN);
  }

  public long firstTimestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_FIRST_TIMESTAMP, ByteOrder.BIG_ENDIAN);
  }

  public long maxTimestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_MAX_TIMESTAMP, ByteOrder.BIG_ENDIAN);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID, ByteOrder.BIG_ENDIAN);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH, ByteOrder.BIG_ENDIAN);
  }

  public int baseSequence() {
    return buffer().getInt(offset() + FIELD_OFFSET_BASE_SEQUENCE, ByteOrder.BIG_ENDIAN);
  }

  public int recordCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_RECORD_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public RecordBatchFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public RecordBatchFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_RECORD_COUNT + FIELD_SIZE_RECORD_COUNT;
  }

  @Override
  public String toString() {
    return String.format("RECORD_BATCH [baseOffset=%d, length=%d, leaderEpoch=%d, magic=%d, crc=%d, attributes=%d, lastOffsetDelta=%d, firstTimestamp=%d, maxTimestamp=%d, producerId=%d, producerEpoch=%d, baseSequence=%d, recordCount=%d]", baseOffset(), length(), leaderEpoch(), magic(), crc(), attributes(), lastOffsetDelta(), firstTimestamp(), maxTimestamp(), producerId(), producerEpoch(), baseSequence(), recordCount());
  }

  public static final class Builder extends Flyweight.Builder<RecordBatchFW> {
    private static final int INDEX_BASE_OFFSET = 0;

    private static final int INDEX_LENGTH = 1;

    private static final int INDEX_LEADER_EPOCH = 2;

    private static final int INDEX_MAGIC = 3;

    private static final int INDEX_CRC = 4;

    private static final int INDEX_ATTRIBUTES = 5;

    private static final int INDEX_LAST_OFFSET_DELTA = 6;

    private static final int INDEX_FIRST_TIMESTAMP = 7;

    private static final int INDEX_MAX_TIMESTAMP = 8;

    private static final int INDEX_PRODUCER_ID = 9;

    private static final int INDEX_PRODUCER_EPOCH = 10;

    private static final int INDEX_BASE_SEQUENCE = 11;

    private static final int INDEX_RECORD_COUNT = 12;

    private static final int FIELD_COUNT = 13;

    private int lastFieldSet = -1;

    public Builder() {
      super(new RecordBatchFW());
    }

    public Builder baseOffset(long value) {
      assert lastFieldSet == INDEX_BASE_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_BASE_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_BASE_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder length(int value) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LENGTH;
      limit(newLimit);
      return this;
    }

    public Builder leaderEpoch(int value) {
      assert lastFieldSet == INDEX_LEADER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_LEADER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LEADER_EPOCH;
      limit(newLimit);
      return this;
    }

    public Builder magic(byte value) {
      assert lastFieldSet == INDEX_MAGIC - 1;
      int newLimit = limit() + FIELD_SIZE_MAGIC;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_MAGIC;
      limit(newLimit);
      return this;
    }

    public Builder crc(int value) {
      assert lastFieldSet == INDEX_CRC - 1;
      int newLimit = limit() + FIELD_SIZE_CRC;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CRC;
      limit(newLimit);
      return this;
    }

    public Builder attributes(short value) {
      assert lastFieldSet == INDEX_ATTRIBUTES - 1;
      int newLimit = limit() + FIELD_SIZE_ATTRIBUTES;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ATTRIBUTES;
      limit(newLimit);
      return this;
    }

    public Builder lastOffsetDelta(int value) {
      assert lastFieldSet == INDEX_LAST_OFFSET_DELTA - 1;
      int newLimit = limit() + FIELD_SIZE_LAST_OFFSET_DELTA;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LAST_OFFSET_DELTA;
      limit(newLimit);
      return this;
    }

    public Builder firstTimestamp(long value) {
      assert lastFieldSet == INDEX_FIRST_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_FIRST_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_FIRST_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder maxTimestamp(long value) {
      assert lastFieldSet == INDEX_MAX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_MAX_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MAX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
      limit(newLimit);
      return this;
    }

    public Builder baseSequence(int value) {
      assert lastFieldSet == INDEX_BASE_SEQUENCE - 1;
      int newLimit = limit() + FIELD_SIZE_BASE_SEQUENCE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_BASE_SEQUENCE;
      limit(newLimit);
      return this;
    }

    public Builder recordCount(int value) {
      assert lastFieldSet == INDEX_RECORD_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_RECORD_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_RECORD_COUNT;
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
    public Builder set(RecordBatchFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public RecordBatchFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
