// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.metadata;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MetadataRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC_COUNT = 0;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  public static final int FIELD_OFFSET_TOPIC_NAME = FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;

  public static final int FIELD_OFFSET_ALLOW_AUTO_TOPIC_CREATION = 0;

  private static final int FIELD_SIZE_ALLOW_AUTO_TOPIC_CREATION = 1;

  private final String16FW topicNameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int topicCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  public String16FW topicName() {
    return topicNameRO;
  }

  public byte allow_auto_topic_creation() {
    return buffer().getByte(topicNameRO.limit() + FIELD_OFFSET_ALLOW_AUTO_TOPIC_CREATION);
  }

  @Override
  public MetadataRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicNameRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC_NAME, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MetadataRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicNameRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC_NAME, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicNameRO.limit() + FIELD_OFFSET_ALLOW_AUTO_TOPIC_CREATION + FIELD_SIZE_ALLOW_AUTO_TOPIC_CREATION;
  }

  @Override
  public String toString() {
    return String.format("METADATA_REQUEST [topicCount=%d, topicName=%s, allow_auto_topic_creation=%d]", topicCount(), topicNameRO.asString(), allow_auto_topic_creation());
  }

  public static final class Builder extends Flyweight.Builder<MetadataRequestFW> {
    private static final int INDEX_TOPIC_COUNT = 0;

    public static final int DEFAULT_TOPIC_COUNT = 1;

    private static final int INDEX_TOPIC_NAME = 1;

    private static final int INDEX_ALLOW_AUTO_TOPIC_CREATION = 2;

    public static final byte DEFAULT_ALLOW_AUTO_TOPIC_CREATION = 0;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder topicNameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MetadataRequestFW());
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

    private String16FW.Builder topicName() {
      if (lastFieldSet < INDEX_TOPIC_COUNT) {
        topicCount(DEFAULT_TOPIC_COUNT);
      }
      assert lastFieldSet == INDEX_TOPIC_NAME - 1;
      return topicNameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topicName(String value) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder topicName(String16FW value) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(value);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder topicName(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicNameRW = topicName();
      topicNameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC_NAME;
      limit(topicNameRW.build().limit());
      return this;
    }

    public Builder allow_auto_topic_creation(byte value) {
      assert lastFieldSet == INDEX_ALLOW_AUTO_TOPIC_CREATION - 1;
      int newLimit = limit() + FIELD_SIZE_ALLOW_AUTO_TOPIC_CREATION;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_ALLOW_AUTO_TOPIC_CREATION;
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
    public Builder set(MetadataRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MetadataRequestFW build() {
      if (lastFieldSet < INDEX_ALLOW_AUTO_TOPIC_CREATION) {
        allow_auto_topic_creation(DEFAULT_ALLOW_AUTO_TOPIC_CREATION);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
