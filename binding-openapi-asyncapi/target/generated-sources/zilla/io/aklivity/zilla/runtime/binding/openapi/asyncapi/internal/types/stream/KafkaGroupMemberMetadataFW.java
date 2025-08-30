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

public final class KafkaGroupMemberMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_CONSUMER_ID = 0;

  public static final int FIELD_OFFSET_TOPICS = 0;

  private final String16FW consumerIdRO = new String16FW();

  private final Array32FW<KafkaGroupTopicMetadataFW> topicsRO = new Array32FW<KafkaGroupTopicMetadataFW>(new KafkaGroupTopicMetadataFW());

  public String16FW consumerId() {
    return consumerIdRO;
  }

  public Array32FW<KafkaGroupTopicMetadataFW> topics() {
    return topicsRO;
  }

  @Override
  public KafkaGroupMemberMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    consumerIdRO.wrap(buffer, offset + FIELD_OFFSET_CONSUMER_ID, maxLimit);
    topicsRO.wrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_TOPICS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaGroupMemberMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == consumerIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CONSUMER_ID, maxLimit)) {
      return null;
    }
    if (null == topicsRO.tryWrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_TOPICS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_GROUP_MEMBER_METADATA [consumerId=%s, topics=%s]", consumerIdRO.asString(), topics());
  }

  public static final class Builder extends Flyweight.Builder<KafkaGroupMemberMetadataFW> {
    private static final int INDEX_CONSUMER_ID = 0;

    private static final int INDEX_TOPICS = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder consumerIdRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaGroupTopicMetadataFW.Builder, KafkaGroupTopicMetadataFW> topicsRW = new Array32FW.Builder<KafkaGroupTopicMetadataFW.Builder, KafkaGroupTopicMetadataFW>(new KafkaGroupTopicMetadataFW.Builder(), new KafkaGroupTopicMetadataFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaGroupMemberMetadataFW());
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

    public Builder topics(
        Consumer<Array32FW.Builder<KafkaGroupTopicMetadataFW.Builder, KafkaGroupTopicMetadataFW>> mutator) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      Array32FW.Builder<KafkaGroupTopicMetadataFW.Builder, KafkaGroupTopicMetadataFW> topicsRW = this.topicsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(topicsRW);
      limit(topicsRW.build().limit());
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topics(Array32FW<KafkaGroupTopicMetadataFW> field) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topicsItem(Consumer<KafkaGroupTopicMetadataFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_TOPICS - 1;
      if (lastFieldSet < INDEX_TOPICS) {
        topicsRW.wrap(buffer(), limit(), maxLimit());
      }
      topicsRW.item(mutator);
      limit(topicsRW.build().limit());
      lastFieldSet = INDEX_TOPICS;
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
    public Builder set(KafkaGroupMemberMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaGroupMemberMetadataFW build() {
      if (lastFieldSet < INDEX_TOPICS) {
        topics(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
