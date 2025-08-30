// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProducePartitionRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_RECORD_SET_LENGTH = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_RECORD_SET_LENGTH = 4;

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int recordSetLength() {
    return buffer().getInt(offset() + FIELD_OFFSET_RECORD_SET_LENGTH, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ProducePartitionRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProducePartitionRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_RECORD_SET_LENGTH + FIELD_SIZE_RECORD_SET_LENGTH;
  }

  @Override
  public String toString() {
    return String.format("PRODUCE_PARTITION_REQUEST [partitionId=%d, recordSetLength=%d]", partitionId(), recordSetLength());
  }

  public static final class Builder extends Flyweight.Builder<ProducePartitionRequestFW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_RECORD_SET_LENGTH = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProducePartitionRequestFW());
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

    public Builder recordSetLength(int value) {
      assert lastFieldSet == INDEX_RECORD_SET_LENGTH - 1;
      int newLimit = limit() + FIELD_SIZE_RECORD_SET_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_RECORD_SET_LENGTH;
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
    public Builder set(ProducePartitionRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProducePartitionRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
