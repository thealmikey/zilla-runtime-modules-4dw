// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaProduceBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TRANSACTION = 0;

  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_PARTITION = 0;

  private final String8FW transactionRO = new String8FW();

  private final String16FW topicRO = new String16FW();

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  public String8FW transaction() {
    return transactionRO;
  }

  public String16FW topic() {
    return topicRO;
  }

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  @Override
  public KafkaProduceBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    transactionRO.wrap(buffer, offset + FIELD_OFFSET_TRANSACTION, maxLimit);
    topicRO.wrap(buffer, transactionRO.limit() + FIELD_OFFSET_TOPIC, maxLimit);
    partitionRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaProduceBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == transactionRO.tryWrap(buffer, offset + FIELD_OFFSET_TRANSACTION, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, transactionRO.limit() + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_PRODUCE_BEGIN_EX [transaction=%s, topic=%s, partition=%s]", transactionRO.asString(), topicRO.asString(), partition());
  }

  public static final class Builder extends Flyweight.Builder<KafkaProduceBeginExFW> {
    private static final int INDEX_TRANSACTION = 0;

    private static final int INDEX_TOPIC = 1;

    private static final int INDEX_PARTITION = 2;

    private static final int FIELD_COUNT = 3;

    private final String8FW.Builder transactionRW = new String8FW.Builder();

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaProduceBeginExFW());
    }

    private String8FW.Builder transaction() {
      assert lastFieldSet == INDEX_TRANSACTION - 1;
      return transactionRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder transaction(String value) {
      String8FW.Builder transactionRW = transaction();
      transactionRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
    }

    public Builder transaction(String8FW value) {
      String8FW.Builder transactionRW = transaction();
      transactionRW.set(value);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
    }

    public Builder transaction(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder transactionRW = transaction();
      transactionRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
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
    public Builder set(KafkaProduceBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaProduceBeginExFW build() {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
