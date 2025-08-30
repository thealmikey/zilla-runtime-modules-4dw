// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCreateTopicsResponseBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_THROTTLE = 0;

  private static final int FIELD_SIZE_THROTTLE = 4;

  public static final int FIELD_OFFSET_TOPICS = FIELD_OFFSET_THROTTLE + FIELD_SIZE_THROTTLE;

  private final Array32FW<KafkaCreateTopicStatusFW> topicsRO = new Array32FW<KafkaCreateTopicStatusFW>(new KafkaCreateTopicStatusFW());

  public int throttle() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE);
  }

  public Array32FW<KafkaCreateTopicStatusFW> topics() {
    return topicsRO;
  }

  @Override
  public KafkaCreateTopicsResponseBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicsRO.wrap(buffer, offset + FIELD_OFFSET_TOPICS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCreateTopicsResponseBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicsRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPICS, maxLimit)) {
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
    return String.format("KAFKA_CREATE_TOPICS_RESPONSE_BEGIN_EX [throttle=%d, topics=%s]", throttle(), topics());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCreateTopicsResponseBeginExFW> {
    private static final int INDEX_THROTTLE = 0;

    private static final int INDEX_TOPICS = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<KafkaCreateTopicStatusFW.Builder, KafkaCreateTopicStatusFW> topicsRW = new Array32FW.Builder<KafkaCreateTopicStatusFW.Builder, KafkaCreateTopicStatusFW>(new KafkaCreateTopicStatusFW.Builder(), new KafkaCreateTopicStatusFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCreateTopicsResponseBeginExFW());
    }

    public Builder throttle(int value) {
      assert lastFieldSet == INDEX_THROTTLE - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_THROTTLE;
      limit(newLimit);
      return this;
    }

    public Builder topics(
        Consumer<Array32FW.Builder<KafkaCreateTopicStatusFW.Builder, KafkaCreateTopicStatusFW>> mutator) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      Array32FW.Builder<KafkaCreateTopicStatusFW.Builder, KafkaCreateTopicStatusFW> topicsRW = this.topicsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(topicsRW);
      limit(topicsRW.build().limit());
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topics(Array32FW<KafkaCreateTopicStatusFW> field) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topicsItem(Consumer<KafkaCreateTopicStatusFW.Builder> mutator) {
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
    public Builder set(KafkaCreateTopicsResponseBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCreateTopicsResponseBeginExFW build() {
      if (lastFieldSet < INDEX_TOPICS) {
        topics(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
