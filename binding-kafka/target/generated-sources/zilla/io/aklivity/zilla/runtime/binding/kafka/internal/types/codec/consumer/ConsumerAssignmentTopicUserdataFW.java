// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.consumer;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConsumerAssignmentTopicUserdataFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_USERDATA_LENGTH = 0;

  private static final int FIELD_SIZE_USERDATA_LENGTH = 4;

  public static final int FIELD_OFFSET_USERDATA = FIELD_OFFSET_USERDATA_LENGTH + FIELD_SIZE_USERDATA_LENGTH;

  private final String16FW topicRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final OctetsFW userdataRO = new OctetsFW();

  public String16FW topic() {
    return topicRO;
  }

  public long userdataLength() {
    return (long)(buffer().getInt(topicRO.limit() + FIELD_OFFSET_USERDATA_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  public OctetsFW userdata() {
    return userdataRO;
  }

  @Override
  public ConsumerAssignmentTopicUserdataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    userdataRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_USERDATA, topicRO.limit() + FIELD_OFFSET_USERDATA + (int) userdataLength());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConsumerAssignmentTopicUserdataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    int limit;
    limit = topicRO.limit() + FIELD_OFFSET_USERDATA + (int) userdataLength();
    if (limit > maxLimit || null == userdataRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_USERDATA, limit)) {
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
    return String.format("CONSUMER_ASSIGNMENT_TOPIC_USERDATA [topic=%s, userdataLength=%d, userdata=%s]", topicRO.asString(), userdataLength(), userdata());
  }

  public static final class Builder extends Flyweight.Builder<ConsumerAssignmentTopicUserdataFW> {
    private static final int INDEX_TOPIC = 0;

    public static final long DEFAULT_USERDATA_LENGTH = 0;

    private static final int INDEX_USERDATA = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder topicRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int dynamicOffsetUserdataLength;

    private final OctetsFW.Builder userdataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConsumerAssignmentTopicUserdataFW());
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

    private Builder userdataLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"userdataLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"userdataLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_USERDATA_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      dynamicOffsetUserdataLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder userdata() {
      userdataLength(DEFAULT_USERDATA_LENGTH);
      assert lastFieldSet == INDEX_USERDATA - 1;
      return userdataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder userdata(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder userdataRW = userdata();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"userdata\" that does not default to null");
      }
      userdataRW.set(value);
      newLimit = userdataRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder userdataRW = userdata();
      mutator.accept(userdataRW);
      int newLimit = userdataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder userdataRW = userdata();
      userdataRW.set(buffer, offset, length);
      int newLimit = userdataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetUserdataLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetUserdataLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(ConsumerAssignmentTopicUserdataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConsumerAssignmentTopicUserdataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
