// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.rebalance;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class PartitionIndexFW extends Flyweight {
  public static final int FIELD_OFFSET_INDEX = 0;

  private static final int FIELD_SIZE_INDEX = 4;

  public int index() {
    return buffer().getInt(offset() + FIELD_OFFSET_INDEX);
  }

  @Override
  public PartitionIndexFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public PartitionIndexFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_INDEX + FIELD_SIZE_INDEX;
  }

  @Override
  public String toString() {
    return String.format("PARTITION_INDEX [index=%d]", index());
  }

  public static final class Builder extends Flyweight.Builder<PartitionIndexFW> {
    private static final int INDEX_INDEX = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new PartitionIndexFW());
    }

    public Builder index(int value) {
      assert lastFieldSet == INDEX_INDEX - 1;
      int newLimit = limit() + FIELD_SIZE_INDEX;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_INDEX;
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
    public Builder set(PartitionIndexFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public PartitionIndexFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
