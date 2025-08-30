// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetFetchPartitionResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION_INDEX = 0;

  private static final int FIELD_SIZE_PARTITION_INDEX = 4;

  public static final int FIELD_OFFSET_COMMITTED_OFFSET = FIELD_OFFSET_PARTITION_INDEX + FIELD_SIZE_PARTITION_INDEX;

  private static final int FIELD_SIZE_COMMITTED_OFFSET = 8;

  public static final int FIELD_OFFSET_COMMITTED_LEADER_EPOCH = FIELD_OFFSET_COMMITTED_OFFSET + FIELD_SIZE_COMMITTED_OFFSET;

  private static final int FIELD_SIZE_COMMITTED_LEADER_EPOCH = 4;

  public static final int FIELD_OFFSET_METADATA = FIELD_OFFSET_COMMITTED_LEADER_EPOCH + FIELD_SIZE_COMMITTED_LEADER_EPOCH;

  public static final int FIELD_OFFSET_ERROR_CODE = 0;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  private String16FW metadataRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int partitionIndex() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_INDEX, ByteOrder.BIG_ENDIAN);
  }

  public long committedOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMMITTED_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  public int committedLeaderEpoch() {
    return buffer().getInt(offset() + FIELD_OFFSET_COMMITTED_LEADER_EPOCH, ByteOrder.BIG_ENDIAN);
  }

  public String16FW metadata() {
    return metadataRO;
  }

  public short errorCode() {
    return buffer().getShort(metadataRO.limit() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetFetchPartitionResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    metadataRO.wrap(buffer, offset + FIELD_OFFSET_METADATA, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetFetchPartitionResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return metadataRO.limit() + FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;
  }

  @Override
  public String toString() {
    return String.format("OFFSET_FETCH_PARTITION_RESPONSE [partitionIndex=%d, committedOffset=%d, committedLeaderEpoch=%d, metadata=%s, errorCode=%d]", partitionIndex(), committedOffset(), committedLeaderEpoch(), metadataRO.asString(), errorCode());
  }

  public static final class Builder extends Flyweight.Builder<OffsetFetchPartitionResponseFW> {
    private static final int INDEX_PARTITION_INDEX = 0;

    private static final int INDEX_COMMITTED_OFFSET = 1;

    private static final int INDEX_COMMITTED_LEADER_EPOCH = 2;

    private static final int INDEX_METADATA = 3;

    public static final String DEFAULT_METADATA = null;

    private static final int INDEX_ERROR_CODE = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder metadataRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetFetchPartitionResponseFW());
    }

    public Builder partitionIndex(int value) {
      assert lastFieldSet == INDEX_PARTITION_INDEX - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_INDEX;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITION_INDEX;
      limit(newLimit);
      return this;
    }

    public Builder committedOffset(long value) {
      assert lastFieldSet == INDEX_COMMITTED_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_COMMITTED_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_COMMITTED_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder committedLeaderEpoch(int value) {
      assert lastFieldSet == INDEX_COMMITTED_LEADER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_COMMITTED_LEADER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_COMMITTED_LEADER_EPOCH;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder metadata() {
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

    public Builder errorCode(short value) {
      if (lastFieldSet < INDEX_METADATA) {
        metadata((String) null);
      }
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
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
    public Builder set(OffsetFetchPartitionResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetFetchPartitionResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
