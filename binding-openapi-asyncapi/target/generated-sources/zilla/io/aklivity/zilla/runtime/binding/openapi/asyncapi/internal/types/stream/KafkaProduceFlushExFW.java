// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaProduceFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION = 0;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_ERROR = 0;

  private static final int FIELD_SIZE_ERROR = 4;

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public KafkaKeyFW key() {
    return keyRO;
  }

  public int error() {
    return buffer().getInt(keyRO.limit() + FIELD_OFFSET_ERROR);
  }

  @Override
  public KafkaProduceFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit);
    keyRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaProduceFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return keyRO.limit() + FIELD_OFFSET_ERROR + FIELD_SIZE_ERROR;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_PRODUCE_FLUSH_EX [partition=%s, key=%s, error=%d]", partition(), key(), error());
  }

  public static final class Builder extends Flyweight.Builder<KafkaProduceFlushExFW> {
    private static final int INDEX_PARTITION = 0;

    private static final int INDEX_KEY = 1;

    private static final int INDEX_ERROR = 2;

    public static final int DEFAULT_ERROR = 0;

    private static final int FIELD_COUNT = 3;

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaProduceFlushExFW());
    }

    public Builder partition(Consumer<KafkaOffsetFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PARTITION - 1;
      KafkaOffsetFW.Builder partitionRW = this.partitionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionRW);
      limit(partitionRW.build().limit());
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder partition(KafkaOffsetFW field) {
      assert lastFieldSet == INDEX_PARTITION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      KafkaKeyFW.Builder keyRW = this.keyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(keyRW);
      limit(keyRW.build().limit());
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder error(int value) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_ERROR - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_ERROR;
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
    public Builder set(KafkaProduceFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaProduceFlushExFW build() {
      if (lastFieldSet < INDEX_ERROR) {
        error(DEFAULT_ERROR);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
