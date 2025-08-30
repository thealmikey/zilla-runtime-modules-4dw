// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaConsumerFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_PROGRESS = 0;

  public static final int FIELD_OFFSET_LEADER_EPOCH = 0;

  private static final int FIELD_SIZE_LEADER_EPOCH = 4;

  public static final int FIELD_OFFSET_CORRELATION_ID = FIELD_OFFSET_LEADER_EPOCH + FIELD_SIZE_LEADER_EPOCH;

  private static final int FIELD_SIZE_CORRELATION_ID = 8;

  private final KafkaOffsetFW progressRO = new KafkaOffsetFW();

  public KafkaOffsetFW progress() {
    return progressRO;
  }

  public int leaderEpoch() {
    return buffer().getInt(progressRO.limit() + FIELD_OFFSET_LEADER_EPOCH);
  }

  public long correlationId() {
    return buffer().getLong(progressRO.limit() + FIELD_OFFSET_CORRELATION_ID);
  }

  @Override
  public KafkaConsumerFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    progressRO.wrap(buffer, offset + FIELD_OFFSET_PROGRESS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaConsumerFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return String.format("KAFKA_CONSUMER_FLUSH_EX [progress=%s, leaderEpoch=%d, correlationId=%d]", progress(), leaderEpoch(), correlationId());
  }

  public static final class Builder extends Flyweight.Builder<KafkaConsumerFlushExFW> {
    private static final int INDEX_PROGRESS = 0;

    private static final int INDEX_LEADER_EPOCH = 1;

    public static final int DEFAULT_LEADER_EPOCH = -1;

    private static final int INDEX_CORRELATION_ID = 2;

    public static final long DEFAULT_CORRELATION_ID = -1;

    private static final int FIELD_COUNT = 3;

    private final KafkaOffsetFW.Builder progressRW = new KafkaOffsetFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaConsumerFlushExFW());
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

    public Builder leaderEpoch(int value) {
      if (lastFieldSet < INDEX_PROGRESS) {
        progress(b -> { });
      }
      assert lastFieldSet == INDEX_LEADER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_LEADER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_LEADER_EPOCH;
      limit(newLimit);
      return this;
    }

    public Builder correlationId(long value) {
      if (lastFieldSet < INDEX_LEADER_EPOCH) {
        leaderEpoch(DEFAULT_LEADER_EPOCH);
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
    public Builder set(KafkaConsumerFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaConsumerFlushExFW build() {
      if (lastFieldSet < INDEX_CORRELATION_ID) {
        correlationId(DEFAULT_CORRELATION_ID);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
