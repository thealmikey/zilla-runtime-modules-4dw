// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.codec;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Varint32FW;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseKafkaEventIdV1FW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_COUNT = 0;

  private final Varint32FW partitionCountRO = new Varint32FW();

  public int partitionCount() {
    return partitionCountRO.value();
  }

  @Override
  public SseKafkaEventIdV1FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionCountRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION_COUNT, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SseKafkaEventIdV1FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionCountRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION_COUNT, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionCountRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SSE_KAFKA_EVENT_ID_V1 [partitionCount=%s]", partitionCount());
  }

  public static final class Builder extends Flyweight.Builder<SseKafkaEventIdV1FW> {
    private static final int INDEX_PARTITION_COUNT = 0;

    private static final int FIELD_COUNT = 1;

    private final Varint32FW.Builder partitionCountRW = new Varint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SseKafkaEventIdV1FW());
    }

    public Builder partitionCount(int value) {
      assert lastFieldSet == INDEX_PARTITION_COUNT - 1;
      Varint32FW.Builder partitionCountRW = this.partitionCountRW.wrap(buffer(), limit(), maxLimit());
      partitionCountRW.set(value);
      limit(partitionCountRW.build().limit());
      lastFieldSet = INDEX_PARTITION_COUNT;
      return this;
    }

    public Builder partitionCount(Varint32FW field) {
      assert lastFieldSet == INDEX_PARTITION_COUNT - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION_COUNT;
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
    public Builder set(SseKafkaEventIdV1FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SseKafkaEventIdV1FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
