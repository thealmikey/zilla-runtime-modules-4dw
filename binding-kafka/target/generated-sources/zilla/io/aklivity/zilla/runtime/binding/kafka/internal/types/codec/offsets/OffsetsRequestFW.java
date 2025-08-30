// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.offsets;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class OffsetsRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_REPLICA_ID = 0;

  private static final int FIELD_SIZE_REPLICA_ID = 4;

  public static final int FIELD_OFFSET_ISOLATION_LEVEL = FIELD_OFFSET_REPLICA_ID + FIELD_SIZE_REPLICA_ID;

  public static final int FIELD_OFFSET_TOPIC_COUNT = 0;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  private final IsolationLevelFW isolationLevelRO = new IsolationLevelFW();

  public int replicaId() {
    return buffer().getInt(offset() + FIELD_OFFSET_REPLICA_ID, ByteOrder.BIG_ENDIAN);
  }

  public IsolationLevelFW isolationLevel() {
    return isolationLevelRO;
  }

  public int topicCount() {
    return buffer().getInt(isolationLevelRO.limit() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public OffsetsRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    isolationLevelRO.wrap(buffer, offset + FIELD_OFFSET_ISOLATION_LEVEL, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public OffsetsRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == isolationLevelRO.tryWrap(buffer, offset + FIELD_OFFSET_ISOLATION_LEVEL, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return isolationLevelRO.limit() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("OFFSETS_REQUEST [replicaId=%d, isolationLevel=%s, topicCount=%d]", replicaId(), isolationLevel(), topicCount());
  }

  public static final class Builder extends Flyweight.Builder<OffsetsRequestFW> {
    private static final int INDEX_REPLICA_ID = 0;

    public static final int DEFAULT_REPLICA_ID = -1;

    private static final int INDEX_ISOLATION_LEVEL = 1;

    private static final int INDEX_TOPIC_COUNT = 2;

    private static final int FIELD_COUNT = 3;

    private final IsolationLevelFW.Builder isolationLevelRW = new IsolationLevelFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new OffsetsRequestFW());
    }

    public Builder replicaId(int value) {
      assert lastFieldSet == INDEX_REPLICA_ID - 1;
      int newLimit = limit() + FIELD_SIZE_REPLICA_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_REPLICA_ID;
      limit(newLimit);
      return this;
    }

    public Builder isolationLevel(Consumer<IsolationLevelFW.Builder> mutator) {
      if (lastFieldSet < INDEX_REPLICA_ID) {
        replicaId(DEFAULT_REPLICA_ID);
      }
      assert lastFieldSet == INDEX_ISOLATION_LEVEL - 1;
      IsolationLevelFW.Builder isolationLevelRW = this.isolationLevelRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(isolationLevelRW);
      limit(isolationLevelRW.build().limit());
      lastFieldSet = INDEX_ISOLATION_LEVEL;
      return this;
    }

    public Builder isolationLevel(IsolationLevelFW field) {
      if (lastFieldSet < INDEX_REPLICA_ID) {
        replicaId(DEFAULT_REPLICA_ID);
      }
      assert lastFieldSet == INDEX_ISOLATION_LEVEL - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ISOLATION_LEVEL;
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
    public Builder set(OffsetsRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public OffsetsRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
