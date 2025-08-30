// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetFetchRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_TOPIC_COUNT = 0;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  private final String16FW groupIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW groupId() {
    return groupIdRO;
  }

  public int topicCount() {
    return buffer().getInt(groupIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetFetchRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    groupIdRO.wrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetFetchRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return groupIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("OFFSET_FETCH_REQUEST [groupId=%s, topicCount=%d]", groupIdRO.asString(), topicCount());
  }

  public static final class Builder extends Flyweight.Builder<OffsetFetchRequestFW> {
    private static final int INDEX_GROUP_ID = 0;

    private static final int INDEX_TOPIC_COUNT = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder groupIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetFetchRequestFW());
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
    public Builder set(OffsetFetchRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetFetchRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
