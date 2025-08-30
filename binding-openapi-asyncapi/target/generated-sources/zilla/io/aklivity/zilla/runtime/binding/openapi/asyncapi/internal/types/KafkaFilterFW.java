// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaFilterFW extends Flyweight {
  public static final int FIELD_OFFSET_CONDITIONS = 0;

  private final Array32FW<KafkaConditionFW> conditionsRO = new Array32FW<KafkaConditionFW>(new KafkaConditionFW());

  public Array32FW<KafkaConditionFW> conditions() {
    return conditionsRO;
  }

  @Override
  public KafkaFilterFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    conditionsRO.wrap(buffer, offset + FIELD_OFFSET_CONDITIONS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaFilterFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == conditionsRO.tryWrap(buffer, offset + FIELD_OFFSET_CONDITIONS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return conditionsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_FILTER [conditions=%s]", conditions());
  }

  public static final class Builder extends Flyweight.Builder<KafkaFilterFW> {
    private static final int INDEX_CONDITIONS = 0;

    private static final int FIELD_COUNT = 1;

    private final Array32FW.Builder<KafkaConditionFW.Builder, KafkaConditionFW> conditionsRW = new Array32FW.Builder<KafkaConditionFW.Builder, KafkaConditionFW>(new KafkaConditionFW.Builder(), new KafkaConditionFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaFilterFW());
    }

    public Builder conditions(
        Consumer<Array32FW.Builder<KafkaConditionFW.Builder, KafkaConditionFW>> mutator) {
      assert lastFieldSet == INDEX_CONDITIONS - 1;
      Array32FW.Builder<KafkaConditionFW.Builder, KafkaConditionFW> conditionsRW = this.conditionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(conditionsRW);
      limit(conditionsRW.build().limit());
      lastFieldSet = INDEX_CONDITIONS;
      return this;
    }

    public Builder conditions(Array32FW<KafkaConditionFW> field) {
      assert lastFieldSet == INDEX_CONDITIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONDITIONS;
      return this;
    }

    public Builder conditionsItem(Consumer<KafkaConditionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_CONDITIONS - 1;
      if (lastFieldSet < INDEX_CONDITIONS) {
        conditionsRW.wrap(buffer(), limit(), maxLimit());
      }
      conditionsRW.item(mutator);
      limit(conditionsRW.build().limit());
      lastFieldSet = INDEX_CONDITIONS;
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
    public Builder set(KafkaFilterFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaFilterFW build() {
      if (lastFieldSet < INDEX_CONDITIONS) {
        conditions(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
