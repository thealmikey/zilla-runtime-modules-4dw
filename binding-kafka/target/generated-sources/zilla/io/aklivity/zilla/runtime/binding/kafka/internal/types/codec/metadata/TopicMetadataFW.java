// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.metadata;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TopicMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_ERROR_CODE = 0;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_TOPIC = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  public static final int FIELD_OFFSET_IS_INTERNAL = 0;

  private static final int FIELD_SIZE_IS_INTERNAL = 1;

  public static final int FIELD_OFFSET_PARTITION_COUNT = FIELD_OFFSET_IS_INTERNAL + FIELD_SIZE_IS_INTERNAL;

  private static final int FIELD_SIZE_PARTITION_COUNT = 4;

  private final String16FW topicRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public String16FW topic() {
    return topicRO;
  }

  public byte isInternal() {
    return buffer().getByte(topicRO.limit() + FIELD_OFFSET_IS_INTERNAL);
  }

  public int partitionCount() {
    return buffer().getInt(topicRO.limit() + FIELD_OFFSET_PARTITION_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public TopicMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TopicMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicRO.limit() + FIELD_OFFSET_PARTITION_COUNT + FIELD_SIZE_PARTITION_COUNT;
  }

  @Override
  public String toString() {
    return String.format("TOPIC_METADATA [errorCode=%d, topic=%s, isInternal=%d, partitionCount=%d]", errorCode(), topicRO.asString(), isInternal(), partitionCount());
  }

  public static final class Builder extends Flyweight.Builder<TopicMetadataFW> {
    private static final int INDEX_ERROR_CODE = 0;

    private static final int INDEX_TOPIC = 1;

    private static final int INDEX_IS_INTERNAL = 2;

    private static final int INDEX_PARTITION_COUNT = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder topicRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new TopicMetadataFW());
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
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

    public Builder isInternal(byte value) {
      assert lastFieldSet == INDEX_IS_INTERNAL - 1;
      int newLimit = limit() + FIELD_SIZE_IS_INTERNAL;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_IS_INTERNAL;
      limit(newLimit);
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
    public Builder set(TopicMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TopicMetadataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
