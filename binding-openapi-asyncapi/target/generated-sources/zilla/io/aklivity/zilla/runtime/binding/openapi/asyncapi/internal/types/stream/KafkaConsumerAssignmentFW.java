// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaConsumerAssignmentFW extends Flyweight {
  public static final int FIELD_OFFSET_CONSUMER_ID = 0;

  public static final int FIELD_OFFSET_PARTITIONS = 0;

  private final String16FW consumerIdRO = new String16FW();

  private final Array32FW<KafkaTopicPartitionFW> partitionsRO = new Array32FW<KafkaTopicPartitionFW>(new KafkaTopicPartitionFW());

  public String16FW consumerId() {
    return consumerIdRO;
  }

  public Array32FW<KafkaTopicPartitionFW> partitions() {
    return partitionsRO;
  }

  @Override
  public KafkaConsumerAssignmentFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    consumerIdRO.wrap(buffer, offset + FIELD_OFFSET_CONSUMER_ID, maxLimit);
    partitionsRO.wrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaConsumerAssignmentFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == consumerIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CONSUMER_ID, maxLimit)) {
      return null;
    }
    if (null == partitionsRO.tryWrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CONSUMER_ASSIGNMENT [consumerId=%s, partitions=%s]", consumerIdRO.asString(), partitions());
  }

  public static final class Builder extends Flyweight.Builder<KafkaConsumerAssignmentFW> {
    private static final int INDEX_CONSUMER_ID = 0;

    private static final int INDEX_PARTITIONS = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder consumerIdRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW> partitionsRW = new Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW>(new KafkaTopicPartitionFW.Builder(), new KafkaTopicPartitionFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaConsumerAssignmentFW());
    }

    private String16FW.Builder consumerId() {
      assert lastFieldSet == INDEX_CONSUMER_ID - 1;
      return consumerIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder consumerId(String value) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
    }

    public Builder consumerId(String16FW value) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(value);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
    }

    public Builder consumerId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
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
    public Builder set(KafkaConsumerAssignmentFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaConsumerAssignmentFW build() {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
