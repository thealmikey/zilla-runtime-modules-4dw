// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.describe_cluster;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class DescribeClusterResponsePart2FW extends Flyweight {
  public static final int FIELD_OFFSET_CLUSTER_AUTHORIZED_OPERATIONS = 0;

  private static final int FIELD_SIZE_CLUSTER_AUTHORIZED_OPERATIONS = 4;

  public static final int FIELD_OFFSET_TAGGED_FIELDS = FIELD_OFFSET_CLUSTER_AUTHORIZED_OPERATIONS + FIELD_SIZE_CLUSTER_AUTHORIZED_OPERATIONS;

  private final Varuint32FW taggedFieldsRO = new Varuint32FW();

  public int clusterAuthorizedOperations() {
    return buffer().getInt(offset() + FIELD_OFFSET_CLUSTER_AUTHORIZED_OPERATIONS, ByteOrder.BIG_ENDIAN);
  }

  public int taggedFields() {
    return taggedFieldsRO.value();
  }

  @Override
  public DescribeClusterResponsePart2FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    taggedFieldsRO.wrap(buffer, offset + FIELD_OFFSET_TAGGED_FIELDS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public DescribeClusterResponsePart2FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == taggedFieldsRO.tryWrap(buffer, offset + FIELD_OFFSET_TAGGED_FIELDS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return taggedFieldsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("DESCRIBE_CLUSTER_RESPONSE_PART2 [clusterAuthorizedOperations=%d, taggedFields=%s]", clusterAuthorizedOperations(), taggedFields());
  }

  public static final class Builder extends Flyweight.Builder<DescribeClusterResponsePart2FW> {
    private static final int INDEX_CLUSTER_AUTHORIZED_OPERATIONS = 0;

    private static final int INDEX_TAGGED_FIELDS = 1;

    private static final int FIELD_COUNT = 2;

    private final Varuint32FW.Builder taggedFieldsRW = new Varuint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new DescribeClusterResponsePart2FW());
    }

    public Builder clusterAuthorizedOperations(int value) {
      assert lastFieldSet == INDEX_CLUSTER_AUTHORIZED_OPERATIONS - 1;
      int newLimit = limit() + FIELD_SIZE_CLUSTER_AUTHORIZED_OPERATIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CLUSTER_AUTHORIZED_OPERATIONS;
      limit(newLimit);
      return this;
    }

    public Builder taggedFields(int value) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      Varuint32FW.Builder taggedFieldsRW = this.taggedFieldsRW.wrap(buffer(), limit(), maxLimit());
      taggedFieldsRW.set(value);
      limit(taggedFieldsRW.build().limit());
      lastFieldSet = INDEX_TAGGED_FIELDS;
      return this;
    }

    public Builder taggedFields(int value, int padding) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      Varuint32FW.Builder taggedFieldsRW = this.taggedFieldsRW.wrap(buffer(), limit(), maxLimit());
      taggedFieldsRW.set(value, padding);
      limit(taggedFieldsRW.build().limit());
      lastFieldSet = INDEX_TAGGED_FIELDS;
      return this;
    }

    public Builder taggedFields(Varuint32FW field) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TAGGED_FIELDS;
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
    public Builder set(DescribeClusterResponsePart2FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public DescribeClusterResponsePart2FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
