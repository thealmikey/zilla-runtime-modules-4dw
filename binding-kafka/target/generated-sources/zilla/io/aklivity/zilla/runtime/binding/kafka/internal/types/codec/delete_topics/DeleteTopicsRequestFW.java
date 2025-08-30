// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.delete_topics;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class DeleteTopicsRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC_COUNT = 0;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  public int topicCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public DeleteTopicsRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public DeleteTopicsRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("DELETE_TOPICS_REQUEST [topicCount=%d]", topicCount());
  }

  public static final class Builder extends Flyweight.Builder<DeleteTopicsRequestFW> {
    private static final int INDEX_TOPIC_COUNT = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new DeleteTopicsRequestFW());
    }

    public Builder topicCount(int value) {
      assert lastFieldSet == INDEX_TOPIC_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_TOPIC_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TOPIC_COUNT;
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
    public Builder set(DeleteTopicsRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public DeleteTopicsRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
