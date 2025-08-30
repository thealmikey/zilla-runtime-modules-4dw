// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetCommitTopicPartitionResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_INDEX = 0;

  private static final int FIELD_SIZE_PARTITION_INDEX = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_PARTITION_INDEX + FIELD_SIZE_PARTITION_INDEX;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public int partitionIndex() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_INDEX, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetCommitTopicPartitionResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetCommitTopicPartitionResponseFW tryWrap(DirectBuffer buffer, int offset,
      int maxLimit) {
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
    return offset() + FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;
  }

  @Override
  public String toString() {
    return String.format("OFFSET_COMMIT_TOPIC_PARTITION_RESPONSE [partitionIndex=%d, errorCode=%d]", partitionIndex(), errorCode());
  }

  public static final class Builder extends Flyweight.Builder<OffsetCommitTopicPartitionResponseFW> {
    private static final int INDEX_PARTITION_INDEX = 0;

    private static final int INDEX_ERROR_CODE = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetCommitTopicPartitionResponseFW());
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

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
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
    public Builder set(OffsetCommitTopicPartitionResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetCommitTopicPartitionResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
