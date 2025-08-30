// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.metadata;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MetadataResponsePart2FW extends Flyweight {
  public static final int FIELD_OFFSET_CLUSTER_ID = 0;

  public static final int FIELD_OFFSET_CONTROLLER_ID = 0;

  private static final int FIELD_SIZE_CONTROLLER_ID = 4;

  public static final int FIELD_OFFSET_TOPIC_COUNT = FIELD_OFFSET_CONTROLLER_ID + FIELD_SIZE_CONTROLLER_ID;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  private final String16FW clusterIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW clusterId() {
    return clusterIdRO;
  }

  public int controllerId() {
    return buffer().getInt(clusterIdRO.limit() + FIELD_OFFSET_CONTROLLER_ID, ByteOrder.BIG_ENDIAN);
  }

  public int topicCount() {
    return buffer().getInt(clusterIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public MetadataResponsePart2FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    clusterIdRO.wrap(buffer, offset + FIELD_OFFSET_CLUSTER_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MetadataResponsePart2FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == clusterIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CLUSTER_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return clusterIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("METADATA_RESPONSE_PART2 [clusterId=%s, controllerId=%d, topicCount=%d]", clusterIdRO.asString(), controllerId(), topicCount());
  }

  public static final class Builder extends Flyweight.Builder<MetadataResponsePart2FW> {
    private static final int INDEX_CLUSTER_ID = 0;

    private static final int INDEX_CONTROLLER_ID = 1;

    private static final int INDEX_TOPIC_COUNT = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder clusterIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MetadataResponsePart2FW());
    }

    private String16FW.Builder clusterId() {
      assert lastFieldSet == INDEX_CLUSTER_ID - 1;
      return clusterIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clusterId(String value) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(String16FW value) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder controllerId(int value) {
      assert lastFieldSet == INDEX_CONTROLLER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CONTROLLER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CONTROLLER_ID;
      limit(newLimit);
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
    public Builder set(MetadataResponsePart2FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MetadataResponsePart2FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
