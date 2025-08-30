// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.codec;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Varint32FW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Varint64FW;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseKafkaEventIdPartitionV1FW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  public static final int FIELD_OFFSET_PARTITION_OFFSET = 0;

  private final Varint32FW partitionIdRO = new Varint32FW();

  private final Varint64FW partitionOffsetRO = new Varint64FW();

  public int partitionId() {
    return partitionIdRO.value();
  }

  public long partitionOffset() {
    return partitionOffsetRO.value();
  }

  @Override
  public SseKafkaEventIdPartitionV1FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionIdRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION_ID, maxLimit);
    partitionOffsetRO.wrap(buffer, partitionIdRO.limit() + FIELD_OFFSET_PARTITION_OFFSET, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SseKafkaEventIdPartitionV1FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionIdRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION_ID, maxLimit)) {
      return null;
    }
    if (null == partitionOffsetRO.tryWrap(buffer, partitionIdRO.limit() + FIELD_OFFSET_PARTITION_OFFSET, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionOffsetRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SSE_KAFKA_EVENT_ID_PARTITION_V1 [partitionId=%s, partitionOffset=%s]", partitionId(), partitionOffset());
  }

  public static final class Builder extends Flyweight.Builder<SseKafkaEventIdPartitionV1FW> {
    private static final int INDEX_PARTITION_ID = 0;

    private static final int INDEX_PARTITION_OFFSET = 1;

    private static final int FIELD_COUNT = 2;

    private final Varint32FW.Builder partitionIdRW = new Varint32FW.Builder();

    private final Varint64FW.Builder partitionOffsetRW = new Varint64FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SseKafkaEventIdPartitionV1FW());
    }

    public Builder partitionId(int value) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      Varint32FW.Builder partitionIdRW = this.partitionIdRW.wrap(buffer(), limit(), maxLimit());
      partitionIdRW.set(value);
      limit(partitionIdRW.build().limit());
      lastFieldSet = INDEX_PARTITION_ID;
      return this;
    }

    public Builder partitionId(Varint32FW field) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION_ID;
      return this;
    }

    public Builder partitionOffset(long value) {
      assert lastFieldSet == INDEX_PARTITION_OFFSET - 1;
      Varint64FW.Builder partitionOffsetRW = this.partitionOffsetRW.wrap(buffer(), limit(), maxLimit());
      partitionOffsetRW.set(value);
      limit(partitionOffsetRW.build().limit());
      lastFieldSet = INDEX_PARTITION_OFFSET;
      return this;
    }

    public Builder partitionOffset(Varint64FW field) {
      assert lastFieldSet == INDEX_PARTITION_OFFSET - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION_OFFSET;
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
    public Builder set(SseKafkaEventIdPartitionV1FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SseKafkaEventIdPartitionV1FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
