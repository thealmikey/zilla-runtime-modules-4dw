// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.rebalance;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TopicAssignmentFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_PARTITIONS = 0;

  public static final int FIELD_OFFSET_USERDATA = 0;

  private final String16FW topicRO = new String16FW();

  private final Array32FW<TopicPartitionFW> partitionsRO = new Array32FW<TopicPartitionFW>(new TopicPartitionFW());

  private final Array32FW<ConsumerAssignmentFW> userdataRO = new Array32FW<ConsumerAssignmentFW>(new ConsumerAssignmentFW());

  public String16FW topic() {
    return topicRO;
  }

  public Array32FW<TopicPartitionFW> partitions() {
    return partitionsRO;
  }

  public Array32FW<ConsumerAssignmentFW> userdata() {
    return userdataRO;
  }

  @Override
  public TopicAssignmentFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    partitionsRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit);
    userdataRO.wrap(buffer, partitionsRO.limit() + FIELD_OFFSET_USERDATA, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TopicAssignmentFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == partitionsRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit)) {
      return null;
    }
    if (null == userdataRO.tryWrap(buffer, partitionsRO.limit() + FIELD_OFFSET_USERDATA, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return userdataRO.limit();
  }

  @Override
  public String toString() {
    return String.format("TOPIC_ASSIGNMENT [topic=%s, partitions=%s, userdata=%s]", topicRO.asString(), partitions(), userdata());
  }

  public static final class Builder extends Flyweight.Builder<TopicAssignmentFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_PARTITIONS = 1;

    private static final int INDEX_USERDATA = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final Array32FW.Builder<TopicPartitionFW.Builder, TopicPartitionFW> partitionsRW = new Array32FW.Builder<TopicPartitionFW.Builder, TopicPartitionFW>(new TopicPartitionFW.Builder(), new TopicPartitionFW());

    private final Array32FW.Builder<ConsumerAssignmentFW.Builder, ConsumerAssignmentFW> userdataRW = new Array32FW.Builder<ConsumerAssignmentFW.Builder, ConsumerAssignmentFW>(new ConsumerAssignmentFW.Builder(), new ConsumerAssignmentFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new TopicAssignmentFW());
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

    public Builder partitions(
        Consumer<Array32FW.Builder<TopicPartitionFW.Builder, TopicPartitionFW>> mutator) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      Array32FW.Builder<TopicPartitionFW.Builder, TopicPartitionFW> partitionsRW = this.partitionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionsRW);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitions(Array32FW<TopicPartitionFW> field) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitionsItem(Consumer<TopicPartitionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_PARTITIONS - 1;
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitionsRW.wrap(buffer(), limit(), maxLimit());
      }
      partitionsRW.item(mutator);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder userdata(
        Consumer<Array32FW.Builder<ConsumerAssignmentFW.Builder, ConsumerAssignmentFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_USERDATA - 1;
      Array32FW.Builder<ConsumerAssignmentFW.Builder, ConsumerAssignmentFW> userdataRW = this.userdataRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(userdataRW);
      limit(userdataRW.build().limit());
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdata(Array32FW<ConsumerAssignmentFW> field) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_USERDATA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdataItem(Consumer<ConsumerAssignmentFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet >= INDEX_USERDATA - 1;
      if (lastFieldSet < INDEX_USERDATA) {
        userdataRW.wrap(buffer(), limit(), maxLimit());
      }
      userdataRW.item(mutator);
      limit(userdataRW.build().limit());
      lastFieldSet = INDEX_USERDATA;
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
    public Builder set(TopicAssignmentFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TopicAssignmentFW build() {
      if (lastFieldSet < INDEX_USERDATA) {
        userdata(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
