// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCreateTopicsRequestBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPICS = 0;

  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_VALIDATE_ONLY = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  private static final int FIELD_SIZE_VALIDATE_ONLY = 1;

  private final Array32FW<KafkaCreateTopicFW> topicsRO = new Array32FW<KafkaCreateTopicFW>(new KafkaCreateTopicFW());

  public Array32FW<KafkaCreateTopicFW> topics() {
    return topicsRO;
  }

  public int timeout() {
    return buffer().getInt(topicsRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  public int validateOnly() {
    return (int)(buffer().getByte(topicsRO.limit() + FIELD_OFFSET_VALIDATE_ONLY) & 0xFF);
  }

  @Override
  public KafkaCreateTopicsRequestBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicsRO.wrap(buffer, offset + FIELD_OFFSET_TOPICS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCreateTopicsRequestBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return topicsRO.limit() + FIELD_OFFSET_VALIDATE_ONLY + FIELD_SIZE_VALIDATE_ONLY;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CREATE_TOPICS_REQUEST_BEGIN_EX [topics=%s, timeout=%d, validateOnly=%d]", topics(), timeout(), validateOnly());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCreateTopicsRequestBeginExFW> {
    private static final int INDEX_TOPICS = 0;

    private static final int INDEX_TIMEOUT = 1;

    private static final int INDEX_VALIDATE_ONLY = 2;

    private static final int FIELD_COUNT = 3;

    private final Array32FW.Builder<KafkaCreateTopicFW.Builder, KafkaCreateTopicFW> topicsRW = new Array32FW.Builder<KafkaCreateTopicFW.Builder, KafkaCreateTopicFW>(new KafkaCreateTopicFW.Builder(), new KafkaCreateTopicFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCreateTopicsRequestBeginExFW());
    }

    public Builder topics(
        Consumer<Array32FW.Builder<KafkaCreateTopicFW.Builder, KafkaCreateTopicFW>> mutator) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      Array32FW.Builder<KafkaCreateTopicFW.Builder, KafkaCreateTopicFW> topicsRW = this.topicsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(topicsRW);
      limit(topicsRW.build().limit());
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topics(Array32FW<KafkaCreateTopicFW> field) {
      assert lastFieldSet == INDEX_TOPICS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder topicsItem(Consumer<KafkaCreateTopicFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_TOPICS - 1;
      if (lastFieldSet < INDEX_TOPICS) {
        topicsRW.wrap(buffer(), limit(), maxLimit());
      }
      topicsRW.item(mutator);
      limit(topicsRW.build().limit());
      lastFieldSet = INDEX_TOPICS;
      return this;
    }

    public Builder timeout(int value) {
      if (lastFieldSet < INDEX_TOPICS) {
        topics(b -> { });
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
      limit(newLimit);
      return this;
    }

    public Builder validateOnly(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"validateOnly\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"validateOnly\"", value));
      }
      assert lastFieldSet == INDEX_VALIDATE_ONLY - 1;
      int newLimit = limit() + FIELD_SIZE_VALIDATE_ONLY;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_VALIDATE_ONLY;
      limit(newLimit);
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
    public Builder set(KafkaCreateTopicsRequestBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCreateTopicsRequestBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
