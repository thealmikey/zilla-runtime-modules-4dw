// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class PartitionRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_FETCH_OFFSET = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_FETCH_OFFSET = 8;

  public static final int FIELD_OFFSET_LOG_START_OFFSET = FIELD_OFFSET_FETCH_OFFSET + FIELD_SIZE_FETCH_OFFSET;

  private static final int FIELD_SIZE_LOG_START_OFFSET = 8;

  public static final int FIELD_OFFSET_MAX_BYTES = FIELD_OFFSET_LOG_START_OFFSET + FIELD_SIZE_LOG_START_OFFSET;

  private static final int FIELD_SIZE_MAX_BYTES = 4;

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public long fetchOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_FETCH_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public long logStartOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_LOG_START_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public int maxBytes() {
    return buffer().getInt(offset() + FIELD_OFFSET_MAX_BYTES, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public PartitionRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public PartitionRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_MAX_BYTES + FIELD_SIZE_MAX_BYTES;
  }

  @Override
  public String toString() {
    return String.format("PARTITION_REQUEST [partitionId=%d, fetchOffset=%d, logStartOffset=%d, maxBytes=%d]", partitionId(), fetchOffset(), logStartOffset(), maxBytes());
  }

  public static final class Builder extends Flyweight.Builder<PartitionRequestFW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_FETCH_OFFSET = 1;

    private static final int INDEX_LOG_START_OFFSET = 2;

    public static final long DEFAULT_LOG_START_OFFSET = -1;

    private static final int INDEX_MAX_BYTES = 3;

    private static final int FIELD_COUNT = 4;

    private int lastFieldSet = -1;

    public Builder() {
      super(new PartitionRequestFW());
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

    public Builder fetchOffset(long value) {
      assert lastFieldSet == INDEX_FETCH_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_FETCH_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_FETCH_OFFSET;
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

    public Builder maxBytes(int value) {
      if (lastFieldSet < INDEX_LOG_START_OFFSET) {
        logStartOffset(DEFAULT_LOG_START_OFFSET);
      }
      assert lastFieldSet == INDEX_MAX_BYTES - 1;
      int newLimit = limit() + FIELD_SIZE_MAX_BYTES;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MAX_BYTES;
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
    public Builder set(PartitionRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public PartitionRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
