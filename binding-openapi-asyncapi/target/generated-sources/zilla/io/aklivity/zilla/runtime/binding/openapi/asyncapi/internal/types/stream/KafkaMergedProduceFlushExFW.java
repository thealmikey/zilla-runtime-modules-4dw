// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedProduceFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_HASH_KEY = 0;

  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  private final KafkaKeyFW hashKeyRO = new KafkaKeyFW();

  public KafkaKeyFW hashKey() {
    return hashKeyRO;
  }

  public int partitionId() {
    return buffer().getInt(hashKeyRO.limit() + FIELD_OFFSET_PARTITION_ID);
  }

  @Override
  public KafkaMergedProduceFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    hashKeyRO.wrap(buffer, offset + FIELD_OFFSET_HASH_KEY, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMergedProduceFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == hashKeyRO.tryWrap(buffer, offset + FIELD_OFFSET_HASH_KEY, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return hashKeyRO.limit() + FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_MERGED_PRODUCE_FLUSH_EX [hashKey=%s, partitionId=%d]", hashKey(), partitionId());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedProduceFlushExFW> {
    private static final int INDEX_HASH_KEY = 0;

    private static final int INDEX_PARTITION_ID = 1;

    public static final int DEFAULT_PARTITION_ID = -1;

    private static final int FIELD_COUNT = 2;

    private final KafkaKeyFW.Builder hashKeyRW = new KafkaKeyFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMergedProduceFlushExFW());
    }

    public Builder hashKey(Consumer<KafkaKeyFW.Builder> mutator) {
      assert lastFieldSet == INDEX_HASH_KEY - 1;
      KafkaKeyFW.Builder hashKeyRW = this.hashKeyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(hashKeyRW);
      limit(hashKeyRW.build().limit());
      lastFieldSet = INDEX_HASH_KEY;
      return this;
    }

    public Builder hashKey(KafkaKeyFW field) {
      assert lastFieldSet == INDEX_HASH_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HASH_KEY;
      return this;
    }

    public Builder partitionId(int value) {
      if (lastFieldSet < INDEX_HASH_KEY) {
        hashKey(b -> { });
      }
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PARTITION_ID;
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
    public Builder set(KafkaMergedProduceFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMergedProduceFlushExFW build() {
      if (lastFieldSet < INDEX_PARTITION_ID) {
        partitionId(DEFAULT_PARTITION_ID);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
