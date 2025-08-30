// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.metadata;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.IntUnaryOperator;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class PartitionMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_ERROR_CODE = 0;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_PARTITION_ID = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_LEADER = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_LEADER = 4;

  public static final int FIELD_OFFSET_REPLICA_COUNT = FIELD_OFFSET_LEADER + FIELD_SIZE_LEADER;

  private static final int FIELD_SIZE_REPLICA_COUNT = 4;

  public static final int FIELD_OFFSET_REPLICAS = FIELD_OFFSET_REPLICA_COUNT + FIELD_SIZE_REPLICA_COUNT;

  private static final int FIELD_SIZE_REPLICAS = 4;

  public static final int FIELD_OFFSET_IN_SYNC_REPLICAS_COUNT = 0;

  private static final int FIELD_SIZE_IN_SYNC_REPLICAS_COUNT = 4;

  public static final int FIELD_OFFSET_IN_SYNC_REPLICAS = FIELD_OFFSET_IN_SYNC_REPLICAS_COUNT + FIELD_SIZE_IN_SYNC_REPLICAS_COUNT;

  private static final int FIELD_SIZE_IN_SYNC_REPLICAS = 4;

  public static final int FIELD_OFFSET_OFFLINE_REPLICAS_COUNT = 0;

  private static final int FIELD_SIZE_OFFLINE_REPLICAS_COUNT = 4;

  public static final int FIELD_OFFSET_OFFLINE_REPLICAS = FIELD_OFFSET_OFFLINE_REPLICAS_COUNT + FIELD_SIZE_OFFLINE_REPLICAS_COUNT;

  private static final int FIELD_SIZE_OFFLINE_REPLICAS = 4;

  private int limitReplicas;

  private IntPrimitiveIterator iteratorReplicas;

  private int limitInSyncReplicas;

  private IntPrimitiveIterator iteratorInSyncReplicas;

  private int limitOfflineReplicas;

  private IntPrimitiveIterator iteratorOfflineReplicas;

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public int partitionId() {
    return buffer().getInt(offset() + FIELD_OFFSET_PARTITION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int leader() {
    return buffer().getInt(offset() + FIELD_OFFSET_LEADER, ByteOrder.BIG_ENDIAN);
  }

  public int replicaCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_REPLICA_COUNT, ByteOrder.BIG_ENDIAN);
  }

  public PrimitiveIterator.OfInt replicas() {
    if (iteratorReplicas != null) {
      iteratorReplicas.index = 0;
    }
    return iteratorReplicas;
  }

  public int inSyncReplicasCount() {
    return buffer().getInt(limitReplicas + FIELD_OFFSET_IN_SYNC_REPLICAS_COUNT, ByteOrder.BIG_ENDIAN);
  }

  public PrimitiveIterator.OfInt inSyncReplicas() {
    if (iteratorInSyncReplicas != null) {
      iteratorInSyncReplicas.index = 0;
    }
    return iteratorInSyncReplicas;
  }

  public int offlineReplicasCount() {
    return buffer().getInt(limitInSyncReplicas + FIELD_OFFSET_OFFLINE_REPLICAS_COUNT, ByteOrder.BIG_ENDIAN);
  }

  public PrimitiveIterator.OfInt offlineReplicas() {
    if (iteratorOfflineReplicas != null) {
      iteratorOfflineReplicas.index = 0;
    }
    return iteratorOfflineReplicas;
  }

  @Override
  public PartitionMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final int offsetReplicas = offset + FIELD_OFFSET_REPLICAS;
    iteratorReplicas = replicaCount() == -1 ? null :
        new IntPrimitiveIterator("replicas", offsetReplicas, FIELD_SIZE_REPLICAS, (int) replicaCount(), o -> buffer().getInt(o));
    limitReplicas = replicaCount() == -1 ? offsetReplicas : offsetReplicas + FIELD_SIZE_REPLICAS * (int) replicaCount();
    final int offsetInSyncReplicas = limitReplicas + FIELD_OFFSET_IN_SYNC_REPLICAS;
    iteratorInSyncReplicas = inSyncReplicasCount() == -1 ? null :
        new IntPrimitiveIterator("inSyncReplicas", offsetInSyncReplicas, FIELD_SIZE_IN_SYNC_REPLICAS, (int) inSyncReplicasCount(), o -> buffer().getInt(o));
    limitInSyncReplicas = inSyncReplicasCount() == -1 ? offsetInSyncReplicas : offsetInSyncReplicas + FIELD_SIZE_IN_SYNC_REPLICAS * (int) inSyncReplicasCount();
    final int offsetOfflineReplicas = limitInSyncReplicas + FIELD_OFFSET_OFFLINE_REPLICAS;
    iteratorOfflineReplicas = offlineReplicasCount() == -1 ? null :
        new IntPrimitiveIterator("offlineReplicas", offsetOfflineReplicas, FIELD_SIZE_OFFLINE_REPLICAS, (int) offlineReplicasCount(), o -> buffer().getInt(o));
    limitOfflineReplicas = offlineReplicasCount() == -1 ? offsetOfflineReplicas : offsetOfflineReplicas + FIELD_SIZE_OFFLINE_REPLICAS * (int) offlineReplicasCount();
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public PartitionMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    final int offsetReplicas = offset + FIELD_OFFSET_REPLICAS;
    iteratorReplicas = replicaCount() == -1 ? null :
        new IntPrimitiveIterator("replicas", offsetReplicas, FIELD_SIZE_REPLICAS, (int) replicaCount(), o -> buffer().getInt(o));
    limitReplicas = replicaCount() == -1 ? offsetReplicas : offsetReplicas + FIELD_SIZE_REPLICAS * (int) replicaCount();
    final int offsetInSyncReplicas = limitReplicas + FIELD_OFFSET_IN_SYNC_REPLICAS;
    iteratorInSyncReplicas = inSyncReplicasCount() == -1 ? null :
        new IntPrimitiveIterator("inSyncReplicas", offsetInSyncReplicas, FIELD_SIZE_IN_SYNC_REPLICAS, (int) inSyncReplicasCount(), o -> buffer().getInt(o));
    limitInSyncReplicas = inSyncReplicasCount() == -1 ? offsetInSyncReplicas : offsetInSyncReplicas + FIELD_SIZE_IN_SYNC_REPLICAS * (int) inSyncReplicasCount();
    final int offsetOfflineReplicas = limitInSyncReplicas + FIELD_OFFSET_OFFLINE_REPLICAS;
    iteratorOfflineReplicas = offlineReplicasCount() == -1 ? null :
        new IntPrimitiveIterator("offlineReplicas", offsetOfflineReplicas, FIELD_SIZE_OFFLINE_REPLICAS, (int) offlineReplicasCount(), o -> buffer().getInt(o));
    limitOfflineReplicas = offlineReplicasCount() == -1 ? offsetOfflineReplicas : offsetOfflineReplicas + FIELD_SIZE_OFFLINE_REPLICAS * (int) offlineReplicasCount();
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return limitOfflineReplicas;
  }

  @Override
  public String toString() {
    return String.format("PARTITION_METADATA [errorCode=%d, partitionId=%d, leader=%d, replicaCount=%d, replicas=%s, inSyncReplicasCount=%d, inSyncReplicas=%s, offlineReplicasCount=%d, offlineReplicas=%s]", errorCode(), partitionId(), leader(), replicaCount(), replicas(), inSyncReplicasCount(), inSyncReplicas(), offlineReplicasCount(), offlineReplicas());
  }

  private final class IntPrimitiveIterator implements PrimitiveIterator.OfInt {
    private final String fieldName;

    private final int offset;

    private final int fieldSize;

    private final int count;

    private final IntUnaryOperator accessor;

    private int index;

    IntPrimitiveIterator(String fieldName, int offset, int fieldSize, int count,
        IntUnaryOperator accessor) {
      this.fieldName = fieldName;
      this.offset = offset;
      this.fieldSize = fieldSize;
      this.count = count;
      this.accessor = accessor;
    }

    @Override
    public boolean hasNext() {
      return index < count;
    }

    @Override
    public int nextInt() {
      if (!hasNext()) {
        throw new NoSuchElementException(fieldName + ": " + index);
      }
      return accessor.applyAsInt(offset + fieldSize * index++);
    }

    @Override
    public String toString() {
      StringBuffer result = new StringBuffer().append("[");
      boolean first = true;
      while(hasNext()) {
        if (!first) {
          result.append(", ");
        }
        result.append(nextInt());
        first = false;
      }
      result.append("]");
      return result.toString();
    }
  }

  public static final class Builder extends Flyweight.Builder<PartitionMetadataFW> {
    private static final int INDEX_ERROR_CODE = 0;

    private static final int INDEX_PARTITION_ID = 1;

    private static final int INDEX_LEADER = 2;

    public static final int DEFAULT_REPLICA_COUNT = 0;

    private static final int INDEX_REPLICAS = 3;

    public static final PrimitiveIterator.OfInt DEFAULT_REPLICAS = null;

    public static final int DEFAULT_IN_SYNC_REPLICAS_COUNT = 0;

    private static final int INDEX_IN_SYNC_REPLICAS = 4;

    public static final PrimitiveIterator.OfInt DEFAULT_IN_SYNC_REPLICAS = null;

    public static final int DEFAULT_OFFLINE_REPLICAS_COUNT = 0;

    private static final int INDEX_OFFLINE_REPLICAS = 5;

    public static final PrimitiveIterator.OfInt DEFAULT_OFFLINE_REPLICAS = null;

    private static final int FIELD_COUNT = 6;

    private int dynamicOffsetReplicaCount;

    private int dynamicOffsetReplicas;

    private int dynamicOffsetInSyncReplicasCount;

    private int dynamicOffsetInSyncReplicas;

    private int dynamicOffsetOfflineReplicasCount;

    private int dynamicOffsetOfflineReplicas;

    private int lastFieldSet = -1;

    public Builder() {
      super(new PartitionMetadataFW());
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

    public Builder partitionId(int value) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITION_ID;
      limit(newLimit);
      return this;
    }

    public Builder leader(int value) {
      assert lastFieldSet == INDEX_LEADER - 1;
      int newLimit = limit() + FIELD_SIZE_LEADER;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LEADER;
      limit(newLimit);
      return this;
    }

    private Builder replicaCount(int value) {
      int newLimit = limit() + FIELD_SIZE_REPLICA_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      dynamicOffsetReplicaCount = limit();
      limit(newLimit);
      return this;
    }

    public Builder replicas(PrimitiveIterator.OfInt values) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_REPLICAS;
      if (dynamicOffsetReplicaCount == -1) {
        replicaCount(DEFAULT_REPLICA_COUNT);
      }
      if (values == null || !values.hasNext()) {
        int limit = limit();
        limit(dynamicOffsetReplicaCount);
        replicaCount(values == null ? -1 : 0);
        limit(limit);
        assert lastFieldSet == INDEX_REPLICAS - 1;
        lastFieldSet = INDEX_REPLICAS;
      } else {
        while (values.hasNext()) {
          int value = values.nextInt();
          appendReplicas(value);
        }
      }
      return this;
    }

    public Builder appendReplicas(int value) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_REPLICAS;
      if (lastFieldSet < INDEX_REPLICAS) {
        if (dynamicOffsetReplicaCount == -1) {
          replicaCount(DEFAULT_REPLICA_COUNT);
        }
        assert lastFieldSet == INDEX_REPLICAS - 1;
        dynamicOffsetReplicas = limit();
        lastFieldSet = INDEX_REPLICAS;
      }
      int newLimit = limit() + FIELD_SIZE_REPLICAS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_REPLICAS;
      limit(dynamicOffsetReplicaCount);
      int newSize = (newLimit - dynamicOffsetReplicas) / FIELD_SIZE_REPLICAS;
      replicaCount(newSize);
      limit(newLimit);
      return this;
    }

    private Builder inSyncReplicasCount(int value) {
      if (lastFieldSet < INDEX_REPLICAS) {
        replicas(DEFAULT_REPLICAS);
      }
      int newLimit = limit() + FIELD_SIZE_IN_SYNC_REPLICAS_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      dynamicOffsetInSyncReplicasCount = limit();
      limit(newLimit);
      return this;
    }

    public Builder inSyncReplicas(PrimitiveIterator.OfInt values) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_IN_SYNC_REPLICAS;
      if (dynamicOffsetInSyncReplicasCount == -1) {
        inSyncReplicasCount(DEFAULT_IN_SYNC_REPLICAS_COUNT);
      }
      if (values == null || !values.hasNext()) {
        int limit = limit();
        limit(dynamicOffsetInSyncReplicasCount);
        inSyncReplicasCount(values == null ? -1 : 0);
        limit(limit);
        assert lastFieldSet == INDEX_IN_SYNC_REPLICAS - 1;
        lastFieldSet = INDEX_IN_SYNC_REPLICAS;
      } else {
        while (values.hasNext()) {
          int value = values.nextInt();
          appendInSyncReplicas(value);
        }
      }
      return this;
    }

    public Builder appendInSyncReplicas(int value) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_IN_SYNC_REPLICAS;
      if (lastFieldSet < INDEX_IN_SYNC_REPLICAS) {
        if (dynamicOffsetInSyncReplicasCount == -1) {
          inSyncReplicasCount(DEFAULT_IN_SYNC_REPLICAS_COUNT);
        }
        assert lastFieldSet == INDEX_IN_SYNC_REPLICAS - 1;
        dynamicOffsetInSyncReplicas = limit();
        lastFieldSet = INDEX_IN_SYNC_REPLICAS;
      }
      int newLimit = limit() + FIELD_SIZE_IN_SYNC_REPLICAS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_IN_SYNC_REPLICAS;
      limit(dynamicOffsetInSyncReplicasCount);
      int newSize = (newLimit - dynamicOffsetInSyncReplicas) / FIELD_SIZE_IN_SYNC_REPLICAS;
      inSyncReplicasCount(newSize);
      limit(newLimit);
      return this;
    }

    private Builder offlineReplicasCount(int value) {
      if (lastFieldSet < INDEX_IN_SYNC_REPLICAS) {
        inSyncReplicas(DEFAULT_IN_SYNC_REPLICAS);
      }
      int newLimit = limit() + FIELD_SIZE_OFFLINE_REPLICAS_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      dynamicOffsetOfflineReplicasCount = limit();
      limit(newLimit);
      return this;
    }

    public Builder offlineReplicas(PrimitiveIterator.OfInt values) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_OFFLINE_REPLICAS;
      if (dynamicOffsetOfflineReplicasCount == -1) {
        offlineReplicasCount(DEFAULT_OFFLINE_REPLICAS_COUNT);
      }
      if (values == null || !values.hasNext()) {
        int limit = limit();
        limit(dynamicOffsetOfflineReplicasCount);
        offlineReplicasCount(values == null ? -1 : 0);
        limit(limit);
        assert lastFieldSet == INDEX_OFFLINE_REPLICAS - 1;
        lastFieldSet = INDEX_OFFLINE_REPLICAS;
      } else {
        while (values.hasNext()) {
          int value = values.nextInt();
          appendOfflineReplicas(value);
        }
      }
      return this;
    }

    public Builder appendOfflineReplicas(int value) {
      assert lastFieldSet >= INDEX_LEADER;
      assert lastFieldSet <= INDEX_OFFLINE_REPLICAS;
      if (lastFieldSet < INDEX_OFFLINE_REPLICAS) {
        if (dynamicOffsetOfflineReplicasCount == -1) {
          offlineReplicasCount(DEFAULT_OFFLINE_REPLICAS_COUNT);
        }
        assert lastFieldSet == INDEX_OFFLINE_REPLICAS - 1;
        dynamicOffsetOfflineReplicas = limit();
        lastFieldSet = INDEX_OFFLINE_REPLICAS;
      }
      int newLimit = limit() + FIELD_SIZE_OFFLINE_REPLICAS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_OFFLINE_REPLICAS;
      limit(dynamicOffsetOfflineReplicasCount);
      int newSize = (newLimit - dynamicOffsetOfflineReplicas) / FIELD_SIZE_OFFLINE_REPLICAS;
      offlineReplicasCount(newSize);
      limit(newLimit);
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetReplicaCount = -1;
      dynamicOffsetReplicas = -1;
      dynamicOffsetInSyncReplicasCount = -1;
      dynamicOffsetInSyncReplicas = -1;
      dynamicOffsetOfflineReplicasCount = -1;
      dynamicOffsetOfflineReplicas = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetReplicaCount = -1;
      dynamicOffsetReplicas = -1;
      dynamicOffsetInSyncReplicasCount = -1;
      dynamicOffsetInSyncReplicas = -1;
      dynamicOffsetOfflineReplicasCount = -1;
      dynamicOffsetOfflineReplicas = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(PartitionMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public PartitionMetadataFW build() {
      if (lastFieldSet < INDEX_OFFLINE_REPLICAS) {
        offlineReplicas(DEFAULT_OFFLINE_REPLICAS);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
