// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedConsumerFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_PROGRESS = 0;

  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 8;

  private final KafkaOffsetFW progressRO = new KafkaOffsetFW();

  public KafkaOffsetFW progress() {
    return progressRO;
  }

  public long correlationId() {
    return buffer().getLong(progressRO.limit() + FIELD_OFFSET_CORRELATION_ID);
  }

  @Override
  public KafkaMergedConsumerFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    progressRO.wrap(buffer, offset + FIELD_OFFSET_PROGRESS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMergedConsumerFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == progressRO.tryWrap(buffer, offset + FIELD_OFFSET_PROGRESS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return progressRO.limit() + FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_MERGED_CONSUMER_FLUSH_EX [progress=%s, correlationId=%d]", progress(), correlationId());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedConsumerFlushExFW> {
    private static final int INDEX_PROGRESS = 0;

    private static final int INDEX_CORRELATION_ID = 1;

    public static final long DEFAULT_CORRELATION_ID = -1;

    private static final int FIELD_COUNT = 2;

    private final KafkaOffsetFW.Builder progressRW = new KafkaOffsetFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMergedConsumerFlushExFW());
    }

    public Builder progress(Consumer<KafkaOffsetFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROGRESS - 1;
      KafkaOffsetFW.Builder progressRW = this.progressRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(progressRW);
      limit(progressRW.build().limit());
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder progress(KafkaOffsetFW field) {
      assert lastFieldSet == INDEX_PROGRESS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder correlationId(long value) {
      if (lastFieldSet < INDEX_PROGRESS) {
        progress(b -> { });
      }
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_CORRELATION_ID;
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
    public Builder set(KafkaMergedConsumerFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMergedConsumerFlushExFW build() {
      if (lastFieldSet < INDEX_CORRELATION_ID) {
        correlationId(DEFAULT_CORRELATION_ID);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
