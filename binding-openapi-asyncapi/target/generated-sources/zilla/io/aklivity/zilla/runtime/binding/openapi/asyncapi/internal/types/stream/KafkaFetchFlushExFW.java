// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluation;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluationFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaFilterFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaTransactionFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaFetchFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION = 0;

  public static final int FIELD_OFFSET_TRANSACTIONS = 0;

  public static final int FIELD_OFFSET_FILTERS = 0;

  public static final int FIELD_OFFSET_EVALUATION = 0;

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final Array32FW<KafkaTransactionFW> transactionsRO = new Array32FW<KafkaTransactionFW>(new KafkaTransactionFW());

  private final Array32FW<KafkaFilterFW> filtersRO = new Array32FW<KafkaFilterFW>(new KafkaFilterFW());

  private KafkaEvaluationFW evaluationRO = new KafkaEvaluationFW();

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public Array32FW<KafkaTransactionFW> transactions() {
    return transactionsRO;
  }

  public Array32FW<KafkaFilterFW> filters() {
    return filtersRO;
  }

  public KafkaEvaluationFW evaluation() {
    return evaluationRO;
  }

  @Override
  public KafkaFetchFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit);
    transactionsRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_TRANSACTIONS, maxLimit);
    filtersRO.wrap(buffer, transactionsRO.limit() + FIELD_OFFSET_FILTERS, maxLimit);
    evaluationRO.wrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaFetchFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == transactionsRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_TRANSACTIONS, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, transactionsRO.limit() + FIELD_OFFSET_FILTERS, maxLimit)) {
      return null;
    }
    if (null == evaluationRO.tryWrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return evaluationRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_FETCH_FLUSH_EX [partition=%s, transactions=%s, filters=%s, evaluation=%s]", partition(), transactions(), filters(), evaluation());
  }

  public static final class Builder extends Flyweight.Builder<KafkaFetchFlushExFW> {
    private static final int INDEX_PARTITION = 0;

    private static final int INDEX_TRANSACTIONS = 1;

    private static final int INDEX_FILTERS = 2;

    private static final int INDEX_EVALUATION = 3;

    public static final KafkaEvaluation DEFAULT_EVALUATION = KafkaEvaluation.LAZY;

    private static final int FIELD_COUNT = 4;

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final Array32FW.Builder<KafkaTransactionFW.Builder, KafkaTransactionFW> transactionsRW = new Array32FW.Builder<KafkaTransactionFW.Builder, KafkaTransactionFW>(new KafkaTransactionFW.Builder(), new KafkaTransactionFW());

    private final Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = new Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>(new KafkaFilterFW.Builder(), new KafkaFilterFW());

    private final KafkaEvaluationFW.Builder evaluationRW = new KafkaEvaluationFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaFetchFlushExFW());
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

    public Builder transactions(
        Consumer<Array32FW.Builder<KafkaTransactionFW.Builder, KafkaTransactionFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_TRANSACTIONS - 1;
      Array32FW.Builder<KafkaTransactionFW.Builder, KafkaTransactionFW> transactionsRW = this.transactionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(transactionsRW);
      limit(transactionsRW.build().limit());
      lastFieldSet = INDEX_TRANSACTIONS;
      return this;
    }

    public Builder transactions(Array32FW<KafkaTransactionFW> field) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_TRANSACTIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TRANSACTIONS;
      return this;
    }

    public Builder transactionsItem(Consumer<KafkaTransactionFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet >= INDEX_TRANSACTIONS - 1;
      if (lastFieldSet < INDEX_TRANSACTIONS) {
        transactionsRW.wrap(buffer(), limit(), maxLimit());
      }
      transactionsRW.item(mutator);
      limit(transactionsRW.build().limit());
      lastFieldSet = INDEX_TRANSACTIONS;
      return this;
    }

    public Builder filters(
        Consumer<Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>> mutator) {
      if (lastFieldSet < INDEX_TRANSACTIONS) {
        transactions(b -> { });
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<KafkaFilterFW> field) {
      if (lastFieldSet < INDEX_TRANSACTIONS) {
        transactions(b -> { });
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
      if (lastFieldSet < INDEX_TRANSACTIONS) {
        transactions(b -> { });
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
    public Builder set(KafkaFetchFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaFetchFlushExFW build() {
      if (lastFieldSet < INDEX_EVALUATION) {
        evaluation(b -> b.set(DEFAULT_EVALUATION));
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
