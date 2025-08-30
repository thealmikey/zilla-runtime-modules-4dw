// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDescribeClusterRequestBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_INCLUDE_AUTHORIZED_OPERATIONS = 0;

  private static final int FIELD_SIZE_INCLUDE_AUTHORIZED_OPERATIONS = 1;

  public int includeAuthorizedOperations() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_INCLUDE_AUTHORIZED_OPERATIONS) & 0xFF);
  }

  @Override
  public KafkaDescribeClusterRequestBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDescribeClusterRequestBeginExFW tryWrap(DirectBuffer buffer, int offset,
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
    return offset() + FIELD_OFFSET_INCLUDE_AUTHORIZED_OPERATIONS + FIELD_SIZE_INCLUDE_AUTHORIZED_OPERATIONS;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_DESCRIBE_CLUSTER_REQUEST_BEGIN_EX [includeAuthorizedOperations=%d]", includeAuthorizedOperations());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDescribeClusterRequestBeginExFW> {
    private static final int INDEX_INCLUDE_AUTHORIZED_OPERATIONS = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDescribeClusterRequestBeginExFW());
    }

    public Builder includeAuthorizedOperations(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"includeAuthorizedOperations\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"includeAuthorizedOperations\"", value));
      }
      assert lastFieldSet == INDEX_INCLUDE_AUTHORIZED_OPERATIONS - 1;
      int newLimit = limit() + FIELD_SIZE_INCLUDE_AUTHORIZED_OPERATIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_INCLUDE_AUTHORIZED_OPERATIONS;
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
    public Builder set(KafkaDescribeClusterRequestBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDescribeClusterRequestBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
