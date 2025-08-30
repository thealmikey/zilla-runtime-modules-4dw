// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetCommitTopicResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_PARTITION_COUNT = 0;

  private static final int FIELD_SIZE_PARTITION_COUNT = 4;

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW name() {
    return nameRO;
  }

  public int partitionCount() {
    return buffer().getInt(nameRO.limit() + FIELD_OFFSET_PARTITION_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetCommitTopicResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameRO.wrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetCommitTopicResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return nameRO.limit() + FIELD_OFFSET_PARTITION_COUNT + FIELD_SIZE_PARTITION_COUNT;
  }

  @Override
  public String toString() {
    return String.format("OFFSET_COMMIT_TOPIC_RESPONSE [name=%s, partitionCount=%d]", nameRO.asString(), partitionCount());
  }

  public static final class Builder extends Flyweight.Builder<OffsetCommitTopicResponseFW> {
    private static final int INDEX_NAME = 0;

    private static final int INDEX_PARTITION_COUNT = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetCommitTopicResponseFW());
    }

    private String16FW.Builder name() {
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(String value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(String16FW value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder partitionCount(int value) {
      assert lastFieldSet == INDEX_PARTITION_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITION_COUNT;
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
    public Builder set(OffsetCommitTopicResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetCommitTopicResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
