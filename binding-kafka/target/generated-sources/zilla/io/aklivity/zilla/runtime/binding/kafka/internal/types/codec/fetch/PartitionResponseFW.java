// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class PartitionResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_HIGH_WATERMARK = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_HIGH_WATERMARK = 8;

  public static final int FIELD_OFFSET_LAST_STABLE_OFFSET = FIELD_OFFSET_HIGH_WATERMARK + FIELD_SIZE_HIGH_WATERMARK;

  private static final int FIELD_SIZE_LAST_STABLE_OFFSET = 8;

  public static final int FIELD_OFFSET_LOG_START_OFFSET = FIELD_OFFSET_LAST_STABLE_OFFSET + FIELD_SIZE_LAST_STABLE_OFFSET;

  private static final int FIELD_SIZE_LOG_START_OFFSET = 8;

  public static final int FIELD_OFFSET_ABORTED_TRANSACTION_COUNT = FIELD_OFFSET_LOG_START_OFFSET + FIELD_SIZE_LOG_START_OFFSET;

  private static final int FIELD_SIZE_ABORTED_TRANSACTION_COUNT = 4;

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public long highWatermark() {
    return buffer().getLong(offset() + FIELD_OFFSET_HIGH_WATERMARK, ByteOrder.BIG_ENDIAN);
  }

  public long lastStableOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_LAST_STABLE_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public long logStartOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_LOG_START_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public int abortedTransactionCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_ABORTED_TRANSACTION_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public PartitionResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public PartitionResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_ABORTED_TRANSACTION_COUNT + FIELD_SIZE_ABORTED_TRANSACTION_COUNT;
  }

  @Override
  public String toString() {
    return String.format("PARTITION_RESPONSE [partitionId=%d, errorCode=%d, highWatermark=%d, lastStableOffset=%d, logStartOffset=%d, abortedTransactionCount=%d]", partitionId(), errorCode(), highWatermark(), lastStableOffset(), logStartOffset(), abortedTransactionCount());
  }

  public static final class Builder extends Flyweight.Builder<PartitionResponseFW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_ERROR_CODE = 1;

    private static final int INDEX_HIGH_WATERMARK = 2;

    private static final int INDEX_LAST_STABLE_OFFSET = 3;

    private static final int INDEX_LOG_START_OFFSET = 4;

    private static final int INDEX_ABORTED_TRANSACTION_COUNT = 5;

    private static final int FIELD_COUNT = 6;

    private int lastFieldSet = -1;

    public Builder() {
      super(new PartitionResponseFW());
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

    public Builder highWatermark(long value) {
      assert lastFieldSet == INDEX_HIGH_WATERMARK - 1;
      int newLimit = limit() + FIELD_SIZE_HIGH_WATERMARK;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_HIGH_WATERMARK;
      limit(newLimit);
      return this;
    }

    public Builder lastStableOffset(long value) {
      assert lastFieldSet == INDEX_LAST_STABLE_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_LAST_STABLE_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LAST_STABLE_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder logStartOffset(long value) {
      assert lastFieldSet == INDEX_LOG_START_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_LOG_START_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LOG_START_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder abortedTransactionCount(int value) {
      assert lastFieldSet == INDEX_ABORTED_TRANSACTION_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_ABORTED_TRANSACTION_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ABORTED_TRANSACTION_COUNT;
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
    public Builder set(PartitionResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public PartitionResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
