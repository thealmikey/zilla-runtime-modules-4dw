// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaHeaderFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedProduceDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_DEFERRED = 0;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public static final int FIELD_OFFSET_PARTITION = FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_HASH_KEY = 0;

  public static final int FIELD_OFFSET_HEADERS = 0;

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  private final KafkaKeyFW hashKeyRO = new KafkaKeyFW();

  private final Array32FW<KafkaHeaderFW> headersRO = new Array32FW<KafkaHeaderFW>(new KafkaHeaderFW());

  public int deferred() {
    return buffer().getInt(offset() + FIELD_OFFSET_DEFERRED);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH);
  }

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public KafkaKeyFW key() {
    return keyRO;
  }

  public KafkaKeyFW hashKey() {
    return hashKeyRO;
  }

  public Array32FW<KafkaHeaderFW> headers() {
    return headersRO;
  }

  @Override
  public KafkaMergedProduceDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit);
    keyRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit);
    hashKeyRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_HASH_KEY, maxLimit);
    headersRO.wrap(buffer, hashKeyRO.limit() + FIELD_OFFSET_HEADERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMergedProduceDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (null == hashKeyRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_HASH_KEY, maxLimit)) {
      return null;
    }
    if (null == headersRO.tryWrap(buffer, hashKeyRO.limit() + FIELD_OFFSET_HEADERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return headersRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_MERGED_PRODUCE_DATA_EX [deferred=%d, timestamp=%d, producerId=%d, producerEpoch=%d, partition=%s, key=%s, hashKey=%s, headers=%s]", deferred(), timestamp(), producerId(), producerEpoch(), partition(), key(), hashKey(), headers());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedProduceDataExFW> {
    private static final int INDEX_DEFERRED = 0;

    public static final int DEFAULT_DEFERRED = 0;

    private static final int INDEX_TIMESTAMP = 1;

    public static final long DEFAULT_TIMESTAMP = 0;

    private static final int INDEX_PRODUCER_ID = 2;

    public static final long DEFAULT_PRODUCER_ID = -1;

    private static final int INDEX_PRODUCER_EPOCH = 3;

    public static final short DEFAULT_PRODUCER_EPOCH = -1;

    private static final int INDEX_PARTITION = 4;

    private static final int INDEX_KEY = 5;

    private static final int INDEX_HASH_KEY = 6;

    private static final int INDEX_HEADERS = 7;

    private static final int FIELD_COUNT = 8;

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private final KafkaKeyFW.Builder hashKeyRW = new KafkaKeyFW.Builder();

    private final Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = new Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>(new KafkaHeaderFW.Builder(), new KafkaHeaderFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMergedProduceDataExFW());
    }

    public Builder deferred(int value) {
      assert lastFieldSet == INDEX_DEFERRED - 1;
      int newLimit = limit() + FIELD_SIZE_DEFERRED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DEFERRED;
      limit(newLimit);
      return this;
    }

    public Builder timestamp(long value) {
      if (lastFieldSet < INDEX_DEFERRED) {
        deferred(DEFAULT_DEFERRED);
      }
      assert lastFieldSet == INDEX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_TIMESTAMP) {
        timestamp(DEFAULT_TIMESTAMP);
      }
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      if (lastFieldSet < INDEX_PRODUCER_ID) {
        producerId(DEFAULT_PRODUCER_ID);
      }
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
      limit(newLimit);
      return this;
    }

    public Builder partition(Consumer<KafkaOffsetFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PRODUCER_EPOCH) {
        producerEpoch(DEFAULT_PRODUCER_EPOCH);
      }
      assert lastFieldSet == INDEX_PARTITION - 1;
      KafkaOffsetFW.Builder partitionRW = this.partitionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionRW);
      limit(partitionRW.build().limit());
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder partition(KafkaOffsetFW field) {
      if (lastFieldSet < INDEX_PRODUCER_EPOCH) {
        producerEpoch(DEFAULT_PRODUCER_EPOCH);
      }
      assert lastFieldSet == INDEX_PARTITION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      KafkaKeyFW.Builder keyRW = this.keyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(keyRW);
      limit(keyRW.build().limit());
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder hashKey(Consumer<KafkaKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_HASH_KEY - 1;
      KafkaKeyFW.Builder hashKeyRW = this.hashKeyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(hashKeyRW);
      limit(hashKeyRW.build().limit());
      lastFieldSet = INDEX_HASH_KEY;
      return this;
    }

    public Builder hashKey(KafkaKeyFW field) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_HASH_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HASH_KEY;
      return this;
    }

    public Builder headers(
        Consumer<Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>> mutator) {
      if (lastFieldSet < INDEX_HASH_KEY) {
        hashKey(b -> { });
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = this.headersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(headersRW);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headers(Array32FW<KafkaHeaderFW> field) {
      if (lastFieldSet < INDEX_HASH_KEY) {
        hashKey(b -> { });
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headersItem(Consumer<KafkaHeaderFW.Builder> mutator) {
      if (lastFieldSet < INDEX_HASH_KEY) {
        hashKey(b -> { });
      }
      assert lastFieldSet >= INDEX_HEADERS - 1;
      if (lastFieldSet < INDEX_HEADERS) {
        headersRW.wrap(buffer(), limit(), maxLimit());
      }
      headersRW.item(mutator);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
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
    public Builder set(KafkaMergedProduceDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMergedProduceDataExFW build() {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
