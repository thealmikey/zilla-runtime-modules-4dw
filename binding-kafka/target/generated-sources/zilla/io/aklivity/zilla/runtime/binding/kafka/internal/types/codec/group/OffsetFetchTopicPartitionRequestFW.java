// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetFetchTopicPartitionRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_INDEX = 0;

  private static final int FIELD_SIZE_PARTITION_INDEX = 4;

  public int partitionIndex() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_INDEX, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetFetchTopicPartitionRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetFetchTopicPartitionRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_PARTITION_INDEX + FIELD_SIZE_PARTITION_INDEX;
  }

  @Override
  public String toString() {
    return String.format("OFFSET_FETCH_TOPIC_PARTITION_REQUEST [partitionIndex=%d]", partitionIndex());
  }

  public static final class Builder extends Flyweight.Builder<OffsetFetchTopicPartitionRequestFW> {
    private static final int INDEX_PARTITION_INDEX = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetFetchTopicPartitionRequestFW());
    }

    public Builder partitionIndex(int value) {
      assert lastFieldSet == INDEX_PARTITION_INDEX - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_INDEX;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITION_INDEX;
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
    public Builder set(OffsetFetchTopicPartitionRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetFetchTopicPartitionRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
