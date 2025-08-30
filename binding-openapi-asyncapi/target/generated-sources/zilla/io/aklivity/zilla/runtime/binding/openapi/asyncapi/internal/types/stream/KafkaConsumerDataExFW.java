// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaConsumerDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITIONS = 0;

  public static final int FIELD_OFFSET_ASSIGNMENTS = 0;

  private final Array32FW<KafkaTopicPartitionFW> partitionsRO = new Array32FW<KafkaTopicPartitionFW>(new KafkaTopicPartitionFW());

  private final Array32FW<KafkaConsumerAssignmentFW> assignmentsRO = new Array32FW<KafkaConsumerAssignmentFW>(new KafkaConsumerAssignmentFW());

  public Array32FW<KafkaTopicPartitionFW> partitions() {
    return partitionsRO;
  }

  public Array32FW<KafkaConsumerAssignmentFW> assignments() {
    return assignmentsRO;
  }

  @Override
  public KafkaConsumerDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionsRO.wrap(buffer, offset + FIELD_OFFSET_PARTITIONS, maxLimit);
    assignmentsRO.wrap(buffer, partitionsRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaConsumerDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionsRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITIONS, maxLimit)) {
      return null;
    }
    if (null == assignmentsRO.tryWrap(buffer, partitionsRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return assignmentsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CONSUMER_DATA_EX [partitions=%s, assignments=%s]", partitions(), assignments());
  }

  public static final class Builder extends Flyweight.Builder<KafkaConsumerDataExFW> {
    private static final int INDEX_PARTITIONS = 0;

    private static final int INDEX_ASSIGNMENTS = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW> partitionsRW = new Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW>(new KafkaTopicPartitionFW.Builder(), new KafkaTopicPartitionFW());

    private final Array32FW.Builder<KafkaConsumerAssignmentFW.Builder, KafkaConsumerAssignmentFW> assignmentsRW = new Array32FW.Builder<KafkaConsumerAssignmentFW.Builder, KafkaConsumerAssignmentFW>(new KafkaConsumerAssignmentFW.Builder(), new KafkaConsumerAssignmentFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaConsumerDataExFW());
    }

    public Builder partitions(
        Consumer<Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW>> mutator) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW> partitionsRW = this.partitionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionsRW);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitions(Array32FW<KafkaTopicPartitionFW> field) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitionsItem(Consumer<KafkaTopicPartitionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_PARTITIONS - 1;
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitionsRW.wrap(buffer(), limit(), maxLimit());
      }
      partitionsRW.item(mutator);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder assignments(
        Consumer<Array32FW.Builder<KafkaConsumerAssignmentFW.Builder, KafkaConsumerAssignmentFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      Array32FW.Builder<KafkaConsumerAssignmentFW.Builder, KafkaConsumerAssignmentFW> assignmentsRW = this.assignmentsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(assignmentsRW);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignments(Array32FW<KafkaConsumerAssignmentFW> field) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignmentsItem(Consumer<KafkaConsumerAssignmentFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet >= INDEX_ASSIGNMENTS - 1;
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignmentsRW.wrap(buffer(), limit(), maxLimit());
      }
      assignmentsRW.item(mutator);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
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
    public Builder set(KafkaConsumerDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaConsumerDataExFW build() {
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignments(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
