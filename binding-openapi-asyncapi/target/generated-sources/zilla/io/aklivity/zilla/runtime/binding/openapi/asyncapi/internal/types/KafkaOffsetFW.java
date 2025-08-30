// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaOffsetFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_ID = 0;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_PARTITION_OFFSET = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_PARTITION_OFFSET = 8;

  public static final int FIELD_OFFSET_STABLE_OFFSET = FIELD_OFFSET_PARTITION_OFFSET + FIELD_SIZE_PARTITION_OFFSET;

  private static final int FIELD_SIZE_STABLE_OFFSET = 8;

  public static final int FIELD_OFFSET_LATEST_OFFSET = FIELD_OFFSET_STABLE_OFFSET + FIELD_SIZE_STABLE_OFFSET;

  private static final int FIELD_SIZE_LATEST_OFFSET = 8;

  public static final int FIELD_OFFSET_METADATA = FIELD_OFFSET_LATEST_OFFSET + FIELD_SIZE_LATEST_OFFSET;

  private String16FW metadataRO = new String16FW();

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID);
  }

  public long partitionOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_PARTITION_OFFSET);
  }

  public long stableOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_STABLE_OFFSET);
  }

  public long latestOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_LATEST_OFFSET);
  }

  public String16FW metadata() {
    return metadataRO;
  }

  @Override
  public KafkaOffsetFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    metadataRO.wrap(buffer, offset + FIELD_OFFSET_METADATA, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaOffsetFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == metadataRO.tryWrap(buffer, offset + FIELD_OFFSET_METADATA, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return metadataRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_OFFSET [partitionId=%d, partitionOffset=%d, stableOffset=%d, latestOffset=%d, metadata=%s]", partitionId(), partitionOffset(), stableOffset(), latestOffset(), metadataRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<KafkaOffsetFW> {
    private static final int INDEX_PARTITION_ID = 0;

    public static final int DEFAULT_PARTITION_ID = -1;

    private static final int INDEX_PARTITION_OFFSET = 1;

    public static final long DEFAULT_PARTITION_OFFSET = -1;

    private static final int INDEX_STABLE_OFFSET = 2;

    public static final long DEFAULT_STABLE_OFFSET = -1;

    private static final int INDEX_LATEST_OFFSET = 3;

    public static final long DEFAULT_LATEST_OFFSET = -1;

    private static final int INDEX_METADATA = 4;

    public static final String DEFAULT_METADATA = null;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder metadataRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaOffsetFW());
    }

    public Builder partitionId(int value) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PARTITION_ID;
      limit(newLimit);
      return this;
    }

    public Builder partitionOffset(long value) {
      if (lastFieldSet < INDEX_PARTITION_ID) {
        partitionId(DEFAULT_PARTITION_ID);
      }
      assert lastFieldSet == INDEX_PARTITION_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PARTITION_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder stableOffset(long value) {
      if (lastFieldSet < INDEX_PARTITION_OFFSET) {
        partitionOffset(DEFAULT_PARTITION_OFFSET);
      }
      assert lastFieldSet == INDEX_STABLE_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_STABLE_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_STABLE_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder latestOffset(long value) {
      if (lastFieldSet < INDEX_STABLE_OFFSET) {
        stableOffset(DEFAULT_STABLE_OFFSET);
      }
      assert lastFieldSet == INDEX_LATEST_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_LATEST_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_LATEST_OFFSET;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder metadata() {
      if (lastFieldSet < INDEX_LATEST_OFFSET) {
        latestOffset(DEFAULT_LATEST_OFFSET);
      }
      assert lastFieldSet == INDEX_METADATA - 1;
      return metadataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder metadata(String value) {
      String16FW.Builder metadataRW = metadata();
      metadataRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_METADATA;
      limit(metadataRW.build().limit());
      return this;
    }

    public Builder metadata(String16FW value) {
      String16FW.Builder metadataRW = metadata();
      metadataRW.set(value);
      lastFieldSet = INDEX_METADATA;
      limit(metadataRW.build().limit());
      return this;
    }

    public Builder metadata(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder metadataRW = metadata();
      metadataRW.set(buffer, offset, length);
      lastFieldSet = INDEX_METADATA;
      limit(metadataRW.build().limit());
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
    public Builder set(KafkaOffsetFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaOffsetFW build() {
      if (lastFieldSet < INDEX_METADATA) {
        metadata((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
