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

public final class KafkaConsumerBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_CONSUMER_ID = 0;

  public static final int FIELD_OFFSET_HOST = 0;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  public static final int FIELD_OFFSET_TIMEOUT = FIELD_OFFSET_PORT + FIELD_SIZE_PORT;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_TOPIC = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  public static final int FIELD_OFFSET_PARTITION_IDS = 0;

  private final String16FW groupIdRO = new String16FW();

  private final String16FW consumerIdRO = new String16FW();

  private String16FW hostRO = new String16FW();

  private final String16FW topicRO = new String16FW();

  private final Array32FW<KafkaTopicPartitionFW> partitionIdsRO = new Array32FW<KafkaTopicPartitionFW>(new KafkaTopicPartitionFW());

  public String16FW groupId() {
    return groupIdRO;
  }

  public String16FW consumerId() {
    return consumerIdRO;
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT);
  }

  public int timeout() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  public String16FW topic() {
    return topicRO;
  }

  public Array32FW<KafkaTopicPartitionFW> partitionIds() {
    return partitionIdsRO;
  }

  @Override
  public KafkaConsumerBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    groupIdRO.wrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit);
    consumerIdRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit);
    hostRO.wrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_HOST, maxLimit);
    topicRO.wrap(buffer, hostRO.limit() + FIELD_OFFSET_TOPIC, maxLimit);
    partitionIdsRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION_IDS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaConsumerBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == consumerIdRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, hostRO.limit() + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == partitionIdsRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITION_IDS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return partitionIdsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CONSUMER_BEGIN_EX [groupId=%s, consumerId=%s, host=%s, port=%d, timeout=%d, topic=%s, partitionIds=%s]", groupIdRO.asString(), consumerIdRO.asString(), hostRO.asString(), port(), timeout(), topicRO.asString(), partitionIds());
  }

  public static final class Builder extends Flyweight.Builder<KafkaConsumerBeginExFW> {
    private static final int INDEX_GROUP_ID = 0;

    private static final int INDEX_CONSUMER_ID = 1;

    private static final int INDEX_HOST = 2;

    public static final String DEFAULT_HOST = null;

    private static final int INDEX_PORT = 3;

    public static final int DEFAULT_PORT = 0;

    private static final int INDEX_TIMEOUT = 4;

    private static final int INDEX_TOPIC = 5;

    private static final int INDEX_PARTITION_IDS = 6;

    private static final int FIELD_COUNT = 7;

    private final String16FW.Builder groupIdRW = new String16FW.Builder();

    private final String16FW.Builder consumerIdRW = new String16FW.Builder();

    private final String16FW.Builder hostRW = new String16FW.Builder();

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW> partitionIdsRW = new Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW>(new KafkaTopicPartitionFW.Builder(), new KafkaTopicPartitionFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaConsumerBeginExFW());
    }

    private String16FW.Builder groupId() {
      assert lastFieldSet == INDEX_GROUP_ID - 1;
      return groupIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupId(String value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(String16FW value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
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

    private String16FW.Builder host() {
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(String16FW value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      if (lastFieldSet < INDEX_HOST) {
        host((String) null);
      }
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PORT;
      limit(newLimit);
      return this;
    }

    public Builder timeout(int value) {
      if (lastFieldSet < INDEX_PORT) {
        port(DEFAULT_PORT);
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
      limit(newLimit);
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

    public Builder partitionIds(
        Consumer<Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW>> mutator) {
      assert lastFieldSet == INDEX_PARTITION_IDS - 1;
      Array32FW.Builder<KafkaTopicPartitionFW.Builder, KafkaTopicPartitionFW> partitionIdsRW = this.partitionIdsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionIdsRW);
      limit(partitionIdsRW.build().limit());
      lastFieldSet = INDEX_PARTITION_IDS;
      return this;
    }

    public Builder partitionIds(Array32FW<KafkaTopicPartitionFW> field) {
      assert lastFieldSet == INDEX_PARTITION_IDS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION_IDS;
      return this;
    }

    public Builder partitionIdsItem(Consumer<KafkaTopicPartitionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_PARTITION_IDS - 1;
      if (lastFieldSet < INDEX_PARTITION_IDS) {
        partitionIdsRW.wrap(buffer(), limit(), maxLimit());
      }
      partitionIdsRW.item(mutator);
      limit(partitionIdsRW.build().limit());
      lastFieldSet = INDEX_PARTITION_IDS;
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
    public Builder set(KafkaConsumerBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaConsumerBeginExFW build() {
      if (lastFieldSet < INDEX_PARTITION_IDS) {
        partitionIds(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
