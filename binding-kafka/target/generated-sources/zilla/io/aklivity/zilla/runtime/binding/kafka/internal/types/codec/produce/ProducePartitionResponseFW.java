// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProducePartitionResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_BASE_OFFSET = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_BASE_OFFSET = 8;

  public static final int FIELD_OFFSET_LOG_APPEND_TIME = FIELD_OFFSET_BASE_OFFSET + FIELD_SIZE_BASE_OFFSET;

  private static final int FIELD_SIZE_LOG_APPEND_TIME = 8;

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public long baseOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_BASE_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public long logAppendTime() {
    return buffer().getLong(offset() + FIELD_OFFSET_LOG_APPEND_TIME, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ProducePartitionResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProducePartitionResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_LOG_APPEND_TIME + FIELD_SIZE_LOG_APPEND_TIME;
  }

  @Override
  public String toString() {
    return String.format("PRODUCE_PARTITION_RESPONSE [partitionId=%d, errorCode=%d, baseOffset=%d, logAppendTime=%d]", partitionId(), errorCode(), baseOffset(), logAppendTime());
  }

  public static final class Builder extends Flyweight.Builder<ProducePartitionResponseFW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_ERROR_CODE = 1;

    private static final int INDEX_BASE_OFFSET = 2;

    private static final int INDEX_LOG_APPEND_TIME = 3;

    private static final int FIELD_COUNT = 4;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProducePartitionResponseFW());
    }

    public Builder partitionId(int value) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITION_ID;
      limit(newLimit);
      return this;
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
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

    public Builder logAppendTime(long value) {
      assert lastFieldSet == INDEX_LOG_APPEND_TIME - 1;
      int newLimit = limit() + FIELD_SIZE_LOG_APPEND_TIME;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LOG_APPEND_TIME;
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
    public Builder set(ProducePartitionResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProducePartitionResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
