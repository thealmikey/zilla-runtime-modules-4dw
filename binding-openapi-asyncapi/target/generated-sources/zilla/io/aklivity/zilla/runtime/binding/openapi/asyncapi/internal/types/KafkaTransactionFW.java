// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaTransactionFW extends Flyweight {
  public static final int FIELD_OFFSET_RESULT = 0;

  public static final int FIELD_OFFSET_PRODUCER_ID = 0;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  private final KafkaTransactionResultFW resultRO = new KafkaTransactionResultFW();

  public KafkaTransactionResultFW result() {
    return resultRO;
  }

  public long producerId() {
    return buffer().getLong(resultRO.limit() + FIELD_OFFSET_PRODUCER_ID);
  }

  @Override
  public KafkaTransactionFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    resultRO.wrap(buffer, offset + FIELD_OFFSET_RESULT, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaTransactionFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == resultRO.tryWrap(buffer, offset + FIELD_OFFSET_RESULT, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return resultRO.limit() + FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_TRANSACTION [result=%s, producerId=%d]", result(), producerId());
  }

  public static final class Builder extends Flyweight.Builder<KafkaTransactionFW> {
    private static final int INDEX_RESULT = 0;

    private static final int INDEX_PRODUCER_ID = 1;

    public static final long DEFAULT_PRODUCER_ID = -1;

    private static final int FIELD_COUNT = 2;

    private final KafkaTransactionResultFW.Builder resultRW = new KafkaTransactionResultFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaTransactionFW());
    }

    public Builder result(Consumer<KafkaTransactionResultFW.Builder> mutator) {
      assert lastFieldSet == INDEX_RESULT - 1;
      KafkaTransactionResultFW.Builder resultRW = this.resultRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(resultRW);
      limit(resultRW.build().limit());
      lastFieldSet = INDEX_RESULT;
      return this;
    }

    public Builder result(KafkaTransactionResultFW field) {
      assert lastFieldSet == INDEX_RESULT - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_RESULT;
      return this;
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
    public Builder set(KafkaTransactionFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaTransactionFW build() {
      if (lastFieldSet < INDEX_PRODUCER_ID) {
        producerId(DEFAULT_PRODUCER_ID);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
