// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class PartitionFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_OFFSET_ID = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_OFFSET_ID = 4;

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int offsetId() {
    return buffer().getInt(offset() + FIELD_OFFSET_OFFSET_ID, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public PartitionFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public PartitionFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_OFFSET_ID + FIELD_SIZE_OFFSET_ID;
  }

  @Override
  public String toString() {
    return String.format("PARTITION [partitionId=%d, offsetId=%d]", partitionId(), offsetId());
  }

  public static final class Builder extends Flyweight.Builder<PartitionFW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_OFFSET_ID = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new PartitionFW());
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

    public Builder offsetId(int value) {
      assert lastFieldSet == INDEX_OFFSET_ID - 1;
      int newLimit = limit() + FIELD_SIZE_OFFSET_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_OFFSET_ID;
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
    public Builder set(PartitionFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public PartitionFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
