// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaInitProducerIdBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_PRODUCER_ID = 0;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH);
  }

  @Override
  public KafkaInitProducerIdBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaInitProducerIdBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_INIT_PRODUCER_ID_BEGIN_EX [producerId=%d, producerEpoch=%d]", producerId(), producerEpoch());
  }

  public static final class Builder extends Flyweight.Builder<KafkaInitProducerIdBeginExFW> {
    private static final int INDEX_PRODUCER_ID = 0;

    private static final int INDEX_PRODUCER_EPOCH = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaInitProducerIdBeginExFW());
    }

    public Builder producerId(long value) {
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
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
    public Builder set(KafkaInitProducerIdBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaInitProducerIdBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
