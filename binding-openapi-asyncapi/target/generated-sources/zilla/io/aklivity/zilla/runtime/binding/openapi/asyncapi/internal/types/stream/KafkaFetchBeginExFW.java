// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaDeltaType;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaDeltaTypeFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluation;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluationFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaFilterFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaIsolation;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaIsolationFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaFetchBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_PARTITION = 0;

  public static final int FIELD_OFFSET_FILTERS = 0;

  public static final int FIELD_OFFSET_EVALUATION = 0;

  public static final int FIELD_OFFSET_ISOLATION = 0;

  public static final int FIELD_OFFSET_DELTA_TYPE = 0;

  private final String16FW topicRO = new String16FW();

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final Array32FW<KafkaFilterFW> filtersRO = new Array32FW<KafkaFilterFW>(new KafkaFilterFW());

  private KafkaEvaluationFW evaluationRO = new KafkaEvaluationFW();

  private KafkaIsolationFW isolationRO = new KafkaIsolationFW();

  private KafkaDeltaTypeFW deltaTypeRO = new KafkaDeltaTypeFW();

  public String16FW topic() {
    return topicRO;
  }

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public Array32FW<KafkaFilterFW> filters() {
    return filtersRO;
  }

  public KafkaEvaluationFW evaluation() {
    return evaluationRO;
  }

  public KafkaIsolationFW isolation() {
    return isolationRO;
  }

  public KafkaDeltaTypeFW deltaType() {
    return deltaTypeRO;
  }

  @Override
  public KafkaFetchBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    partitionRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION, maxLimit);
    filtersRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_FILTERS, maxLimit);
    evaluationRO.wrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit);
    isolationRO.wrap(buffer, evaluationRO.limit() + FIELD_OFFSET_ISOLATION, maxLimit);
    deltaTypeRO.wrap(buffer, isolationRO.limit() + FIELD_OFFSET_DELTA_TYPE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaFetchBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_FILTERS, maxLimit)) {
      return null;
    }
    if (null == evaluationRO.tryWrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit)) {
      return null;
    }
    if (null == isolationRO.tryWrap(buffer, evaluationRO.limit() + FIELD_OFFSET_ISOLATION, maxLimit)) {
      return null;
    }
    if (null == deltaTypeRO.tryWrap(buffer, isolationRO.limit() + FIELD_OFFSET_DELTA_TYPE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return deltaTypeRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_FETCH_BEGIN_EX [topic=%s, partition=%s, filters=%s, evaluation=%s, isolation=%s, deltaType=%s]", topicRO.asString(), partition(), filters(), evaluation(), isolation(), deltaType());
  }

  public static final class Builder extends Flyweight.Builder<KafkaFetchBeginExFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_PARTITION = 1;

    private static final int INDEX_FILTERS = 2;

    private static final int INDEX_EVALUATION = 3;

    public static final KafkaEvaluation DEFAULT_EVALUATION = KafkaEvaluation.LAZY;

    private static final int INDEX_ISOLATION = 4;

    public static final KafkaIsolation DEFAULT_ISOLATION = KafkaIsolation.READ_UNCOMMITTED;

    private static final int INDEX_DELTA_TYPE = 5;

    public static final KafkaDeltaType DEFAULT_DELTA_TYPE = KafkaDeltaType.NONE;

    private static final int FIELD_COUNT = 6;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = new Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>(new KafkaFilterFW.Builder(), new KafkaFilterFW());

    private final KafkaEvaluationFW.Builder evaluationRW = new KafkaEvaluationFW.Builder();

    private final KafkaIsolationFW.Builder isolationRW = new KafkaIsolationFW.Builder();

    private final KafkaDeltaTypeFW.Builder deltaTypeRW = new KafkaDeltaTypeFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaFetchBeginExFW());
    }

    private String16FW.Builder topic() {
      assert lastFieldSet == INDEX_TOPIC - 1;
      return topicRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topic(String value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(String16FW value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicRW = topic();
      topicRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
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

    public Builder filters(
        Consumer<Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<KafkaFilterFW> field) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filtersItem(Consumer<KafkaFilterFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet >= INDEX_FILTERS - 1;
      if (lastFieldSet < INDEX_FILTERS) {
        filtersRW.wrap(buffer(), limit(), maxLimit());
      }
      filtersRW.item(mutator);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder evaluation(Consumer<KafkaEvaluationFW.Builder> mutator) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_EVALUATION - 1;
      KafkaEvaluationFW.Builder evaluationRW = this.evaluationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(evaluationRW);
      limit(evaluationRW.build().limit());
      lastFieldSet = INDEX_EVALUATION;
      return this;
    }

    public Builder evaluation(KafkaEvaluationFW field) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_EVALUATION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_EVALUATION;
      return this;
    }

    public Builder isolation(Consumer<KafkaIsolationFW.Builder> mutator) {
      if (lastFieldSet < INDEX_EVALUATION) {
        evaluation(b -> b.set(DEFAULT_EVALUATION));
      }
      assert lastFieldSet == INDEX_ISOLATION - 1;
      KafkaIsolationFW.Builder isolationRW = this.isolationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(isolationRW);
      limit(isolationRW.build().limit());
      lastFieldSet = INDEX_ISOLATION;
      return this;
    }

    public Builder isolation(KafkaIsolationFW field) {
      if (lastFieldSet < INDEX_EVALUATION) {
        evaluation(b -> b.set(DEFAULT_EVALUATION));
      }
      assert lastFieldSet == INDEX_ISOLATION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ISOLATION;
      return this;
    }

    public Builder deltaType(Consumer<KafkaDeltaTypeFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ISOLATION) {
        isolation(b -> b.set(DEFAULT_ISOLATION));
      }
      assert lastFieldSet == INDEX_DELTA_TYPE - 1;
      KafkaDeltaTypeFW.Builder deltaTypeRW = this.deltaTypeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(deltaTypeRW);
      limit(deltaTypeRW.build().limit());
      lastFieldSet = INDEX_DELTA_TYPE;
      return this;
    }

    public Builder deltaType(KafkaDeltaTypeFW field) {
      if (lastFieldSet < INDEX_ISOLATION) {
        isolation(b -> b.set(DEFAULT_ISOLATION));
      }
      assert lastFieldSet == INDEX_DELTA_TYPE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_DELTA_TYPE;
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
    public Builder set(KafkaFetchBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaFetchBeginExFW build() {
      if (lastFieldSet < INDEX_DELTA_TYPE) {
        deltaType(b -> b.set(DEFAULT_DELTA_TYPE));
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
