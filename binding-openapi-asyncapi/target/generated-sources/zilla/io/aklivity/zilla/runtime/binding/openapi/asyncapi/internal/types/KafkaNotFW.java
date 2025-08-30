// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaNotFW extends Flyweight {
  public static final int FIELD_OFFSET_CONDITION = 0;

  private final KafkaConditionFW conditionRO = new KafkaConditionFW();

  public KafkaConditionFW condition() {
    return conditionRO;
  }

  @Override
  public KafkaNotFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    conditionRO.wrap(buffer, offset + FIELD_OFFSET_CONDITION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaNotFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == conditionRO.tryWrap(buffer, offset + FIELD_OFFSET_CONDITION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return conditionRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_NOT [condition=%s]", condition());
  }

  public static final class Builder extends Flyweight.Builder<KafkaNotFW> {
    private static final int INDEX_CONDITION = 0;

    private static final int FIELD_COUNT = 1;

    private final KafkaConditionFW.Builder conditionRW = new KafkaConditionFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaNotFW());
    }

    public Builder condition(Consumer<KafkaConditionFW.Builder> mutator) {
      assert lastFieldSet == INDEX_CONDITION - 1;
      KafkaConditionFW.Builder conditionRW = this.conditionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(conditionRW);
      limit(conditionRW.build().limit());
      lastFieldSet = INDEX_CONDITION;
      return this;
    }

    public Builder condition(KafkaConditionFW field) {
      assert lastFieldSet == INDEX_CONDITION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONDITION;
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
    public Builder set(KafkaNotFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaNotFW build() {
      if (lastFieldSet < INDEX_CONDITION) {
        condition(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
