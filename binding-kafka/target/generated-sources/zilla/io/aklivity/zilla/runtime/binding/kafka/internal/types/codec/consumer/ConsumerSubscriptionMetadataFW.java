// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.consumer;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConsumerSubscriptionMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_VERSION = 0;

  private static final int FIELD_SIZE_VERSION = 2;

  public static final int FIELD_OFFSET_METADATA_TOPIC_COUNT = FIELD_OFFSET_VERSION + FIELD_SIZE_VERSION;

  private static final int FIELD_SIZE_METADATA_TOPIC_COUNT = 4;

  public short version() {
    return buffer().getShort(offset() + FIELD_OFFSET_VERSION, ByteOrder.BIG_ENDIAN);
  }

  public int metadataTopicCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_METADATA_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ConsumerSubscriptionMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConsumerSubscriptionMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_METADATA_TOPIC_COUNT + FIELD_SIZE_METADATA_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("CONSUMER_SUBSCRIPTION_METADATA [version=%d, metadataTopicCount=%d]", version(), metadataTopicCount());
  }

  public static final class Builder extends Flyweight.Builder<ConsumerSubscriptionMetadataFW> {
    private static final int INDEX_VERSION = 0;

    private static final int INDEX_METADATA_TOPIC_COUNT = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConsumerSubscriptionMetadataFW());
    }

    public Builder version(short value) {
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_VERSION;
      limit(newLimit);
      return this;
    }

    public Builder metadataTopicCount(int value) {
      assert lastFieldSet == INDEX_METADATA_TOPIC_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_METADATA_TOPIC_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_METADATA_TOPIC_COUNT;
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
    public Builder set(ConsumerSubscriptionMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConsumerSubscriptionMetadataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
