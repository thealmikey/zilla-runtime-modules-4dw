// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.consumer;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConsumerAssignmentTopicsUserdataFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPICS_USERDATA = 0;

  private final Array32FW<ConsumerAssignmentTopicUserdataFW> topicsUserdataRO = new Array32FW<ConsumerAssignmentTopicUserdataFW>(new ConsumerAssignmentTopicUserdataFW());

  public Array32FW<ConsumerAssignmentTopicUserdataFW> topicsUserdata() {
    return topicsUserdataRO;
  }

  @Override
  public ConsumerAssignmentTopicsUserdataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicsUserdataRO.wrap(buffer, offset + FIELD_OFFSET_TOPICS_USERDATA, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConsumerAssignmentTopicsUserdataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicsUserdataRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPICS_USERDATA, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicsUserdataRO.limit();
  }

  @Override
  public String toString() {
    return String.format("CONSUMER_ASSIGNMENT_TOPICS_USERDATA [topicsUserdata=%s]", topicsUserdata());
  }

  public static final class Builder extends Flyweight.Builder<ConsumerAssignmentTopicsUserdataFW> {
    private static final int INDEX_TOPICS_USERDATA = 0;

    private static final int FIELD_COUNT = 1;

    private final Array32FW.Builder<ConsumerAssignmentTopicUserdataFW.Builder, ConsumerAssignmentTopicUserdataFW> topicsUserdataRW = new Array32FW.Builder<ConsumerAssignmentTopicUserdataFW.Builder, ConsumerAssignmentTopicUserdataFW>(new ConsumerAssignmentTopicUserdataFW.Builder(), new ConsumerAssignmentTopicUserdataFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConsumerAssignmentTopicsUserdataFW());
    }

    public Builder topicsUserdata(
        Consumer<Array32FW.Builder<ConsumerAssignmentTopicUserdataFW.Builder, ConsumerAssignmentTopicUserdataFW>> mutator) {
      assert lastFieldSet == INDEX_TOPICS_USERDATA - 1;
      Array32FW.Builder<ConsumerAssignmentTopicUserdataFW.Builder, ConsumerAssignmentTopicUserdataFW> topicsUserdataRW = this.topicsUserdataRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(topicsUserdataRW);
      limit(topicsUserdataRW.build().limit());
      lastFieldSet = INDEX_TOPICS_USERDATA;
      return this;
    }

    public Builder topicsUserdata(Array32FW<ConsumerAssignmentTopicUserdataFW> field) {
      assert lastFieldSet == INDEX_TOPICS_USERDATA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TOPICS_USERDATA;
      return this;
    }

    public Builder topicsUserdataItem(Consumer<ConsumerAssignmentTopicUserdataFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_TOPICS_USERDATA - 1;
      if (lastFieldSet < INDEX_TOPICS_USERDATA) {
        topicsUserdataRW.wrap(buffer(), limit(), maxLimit());
      }
      topicsUserdataRW.item(mutator);
      limit(topicsUserdataRW.build().limit());
      lastFieldSet = INDEX_TOPICS_USERDATA;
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
    public Builder set(ConsumerAssignmentTopicsUserdataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConsumerAssignmentTopicsUserdataFW build() {
      if (lastFieldSet < INDEX_TOPICS_USERDATA) {
        topicsUserdata(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
