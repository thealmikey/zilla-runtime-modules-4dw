// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaPartitionFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMetaDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITIONS = 0;

  private final Array32FW<KafkaPartitionFW> partitionsRO = new Array32FW<KafkaPartitionFW>(new KafkaPartitionFW());

  public Array32FW<KafkaPartitionFW> partitions() {
    return partitionsRO;
  }

  @Override
  public KafkaMetaDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionsRO.wrap(buffer, offset + FIELD_OFFSET_PARTITIONS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMetaDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionsRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITIONS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_META_DATA_EX [partitions=%s]", partitions());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMetaDataExFW> {
    private static final int INDEX_PARTITIONS = 0;

    private static final int FIELD_COUNT = 1;

    private final Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW> partitionsRW = new Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW>(new KafkaPartitionFW.Builder(), new KafkaPartitionFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMetaDataExFW());
    }

    public Builder partitions(
        Consumer<Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW>> mutator) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW> partitionsRW = this.partitionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionsRW);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitions(Array32FW<KafkaPartitionFW> field) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitionsItem(Consumer<KafkaPartitionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_PARTITIONS - 1;
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitionsRW.wrap(buffer(), limit(), maxLimit());
      }
      partitionsRW.item(mutator);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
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
    public Builder set(KafkaMetaDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMetaDataExFW build() {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
