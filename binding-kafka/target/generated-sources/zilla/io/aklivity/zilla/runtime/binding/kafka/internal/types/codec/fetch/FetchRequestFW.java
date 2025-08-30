// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FetchRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_REPLICA_ID = 0;

  private static final int FIELD_SIZE_REPLICA_ID = 4;

  public static final int FIELD_OFFSET_MAX_WAIT_TIME_MILLIS = FIELD_OFFSET_REPLICA_ID + FIELD_SIZE_REPLICA_ID;

  private static final int FIELD_SIZE_MAX_WAIT_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_MIN_BYTES = FIELD_OFFSET_MAX_WAIT_TIME_MILLIS + FIELD_SIZE_MAX_WAIT_TIME_MILLIS;

  private static final int FIELD_SIZE_MIN_BYTES = 4;

  public static final int FIELD_OFFSET_MAX_BYTES = FIELD_OFFSET_MIN_BYTES + FIELD_SIZE_MIN_BYTES;

  private static final int FIELD_SIZE_MAX_BYTES = 4;

  public static final int FIELD_OFFSET_ISOLATION_LEVEL = FIELD_OFFSET_MAX_BYTES + FIELD_SIZE_MAX_BYTES;

  private static final int FIELD_SIZE_ISOLATION_LEVEL = 1;

  public static final int FIELD_OFFSET_TOPIC_COUNT = FIELD_OFFSET_ISOLATION_LEVEL + FIELD_SIZE_ISOLATION_LEVEL;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  public int replicaId() {
    return buffer().getInt(offset() + FIELD_OFFSET_REPLICA_ID, ByteOrder.BIG_ENDIAN);
  }

  public int maxWaitTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_MAX_WAIT_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public int minBytes() {
    return buffer().getInt(offset() + FIELD_OFFSET_MIN_BYTES, ByteOrder.BIG_ENDIAN);
  }

  public int maxBytes() {
    return buffer().getInt(offset() + FIELD_OFFSET_MAX_BYTES, ByteOrder.BIG_ENDIAN);
  }

  public byte isolationLevel() {
    return buffer().getByte(offset() + FIELD_OFFSET_ISOLATION_LEVEL);
  }

  public int topicCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public FetchRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FetchRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("FETCH_REQUEST [replicaId=%d, maxWaitTimeMillis=%d, minBytes=%d, maxBytes=%d, isolationLevel=%d, topicCount=%d]", replicaId(), maxWaitTimeMillis(), minBytes(), maxBytes(), isolationLevel(), topicCount());
  }

  public static final class Builder extends Flyweight.Builder<FetchRequestFW> {
    private static final int INDEX_REPLICA_ID = 0;

    public static final int DEFAULT_REPLICA_ID = -1;

    private static final int INDEX_MAX_WAIT_TIME_MILLIS = 1;

    private static final int INDEX_MIN_BYTES = 2;

    private static final int INDEX_MAX_BYTES = 3;

    private static final int INDEX_ISOLATION_LEVEL = 4;

    private static final int INDEX_TOPIC_COUNT = 5;

    private static final int FIELD_COUNT = 6;

    private int lastFieldSet = -1;

    public Builder() {
      super(new FetchRequestFW());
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

    public Builder maxWaitTimeMillis(int value) {
      if (lastFieldSet < INDEX_REPLICA_ID) {
        replicaId(DEFAULT_REPLICA_ID);
      }
      assert lastFieldSet == INDEX_MAX_WAIT_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_MAX_WAIT_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MAX_WAIT_TIME_MILLIS;
      limit(newLimit);
      return this;
    }

    public Builder minBytes(int value) {
      assert lastFieldSet == INDEX_MIN_BYTES - 1;
      int newLimit = limit() + FIELD_SIZE_MIN_BYTES;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MIN_BYTES;
      limit(newLimit);
      return this;
    }

    public Builder maxBytes(int value) {
      assert lastFieldSet == INDEX_MAX_BYTES - 1;
      int newLimit = limit() + FIELD_SIZE_MAX_BYTES;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MAX_BYTES;
      limit(newLimit);
      return this;
    }

    public Builder isolationLevel(byte value) {
      assert lastFieldSet == INDEX_ISOLATION_LEVEL - 1;
      int newLimit = limit() + FIELD_SIZE_ISOLATION_LEVEL;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_ISOLATION_LEVEL;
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
    public Builder set(FetchRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FetchRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
