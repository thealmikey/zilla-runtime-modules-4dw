// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaDeltaFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaHeaderFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaFetchDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_DEFERRED = 0;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_HEADERS_SIZE_MAX = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  private static final int FIELD_SIZE_HEADERS_SIZE_MAX = 4;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_HEADERS_SIZE_MAX + FIELD_SIZE_HEADERS_SIZE_MAX;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_FILTERS = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_FILTERS = 8;

  public static final int FIELD_OFFSET_PARTITION = FIELD_OFFSET_FILTERS + FIELD_SIZE_FILTERS;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_DELTA = 0;

  public static final int FIELD_OFFSET_HEADERS = 0;

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  private final KafkaDeltaFW deltaRO = new KafkaDeltaFW();

  private final Array32FW<KafkaHeaderFW> headersRO = new Array32FW<KafkaHeaderFW>(new KafkaHeaderFW());

  public int deferred() {
    return buffer().getInt(offset() + FIELD_OFFSET_DEFERRED);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
  }

  public int headersSizeMax() {
    return buffer().getInt(offset() + FIELD_OFFSET_HEADERS_SIZE_MAX);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID);
  }

  public long filters() {
    return buffer().getLong(offset() + FIELD_OFFSET_FILTERS);
  }

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public KafkaKeyFW key() {
    return keyRO;
  }

  public KafkaDeltaFW delta() {
    return deltaRO;
  }

  public Array32FW<KafkaHeaderFW> headers() {
    return headersRO;
  }

  @Override
  public KafkaFetchDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit);
    keyRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit);
    deltaRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_DELTA, maxLimit);
    headersRO.wrap(buffer, deltaRO.limit() + FIELD_OFFSET_HEADERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaFetchDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (null == deltaRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_DELTA, maxLimit)) {
      return null;
    }
    if (null == headersRO.tryWrap(buffer, deltaRO.limit() + FIELD_OFFSET_HEADERS, maxLimit)) {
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
    return String.format("KAFKA_FETCH_DATA_EX [deferred=%d, timestamp=%d, headersSizeMax=%d, producerId=%d, filters=%d, partition=%s, key=%s, delta=%s, headers=%s]", deferred(), timestamp(), headersSizeMax(), producerId(), filters(), partition(), key(), delta(), headers());
  }

  public static final class Builder extends Flyweight.Builder<KafkaFetchDataExFW> {
    private static final int INDEX_DEFERRED = 0;

    public static final int DEFAULT_DEFERRED = 0;

    private static final int INDEX_TIMESTAMP = 1;

    public static final long DEFAULT_TIMESTAMP = 0;

    private static final int INDEX_HEADERS_SIZE_MAX = 2;

    public static final int DEFAULT_HEADERS_SIZE_MAX = 4;

    private static final int INDEX_PRODUCER_ID = 3;

    public static final long DEFAULT_PRODUCER_ID = -1;

    private static final int INDEX_FILTERS = 4;

    public static final long DEFAULT_FILTERS = -1;

    private static final int INDEX_PARTITION = 5;

    private static final int INDEX_KEY = 6;

    private static final int INDEX_DELTA = 7;

    private static final int INDEX_HEADERS = 8;

    private static final int FIELD_COUNT = 9;

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private final KafkaDeltaFW.Builder deltaRW = new KafkaDeltaFW.Builder();

    private final Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = new Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>(new KafkaHeaderFW.Builder(), new KafkaHeaderFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaFetchDataExFW());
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

    public Builder headersSizeMax(int value) {
      if (lastFieldSet < INDEX_TIMESTAMP) {
        timestamp(DEFAULT_TIMESTAMP);
      }
      assert lastFieldSet == INDEX_HEADERS_SIZE_MAX - 1;
      int newLimit = limit() + FIELD_SIZE_HEADERS_SIZE_MAX;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_HEADERS_SIZE_MAX;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_HEADERS_SIZE_MAX) {
        headersSizeMax(DEFAULT_HEADERS_SIZE_MAX);
      }
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder filters(long value) {
      if (lastFieldSet < INDEX_PRODUCER_ID) {
        producerId(DEFAULT_PRODUCER_ID);
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      int newLimit = limit() + FIELD_SIZE_FILTERS;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_FILTERS;
      limit(newLimit);
      return this;
    }

    public Builder partition(Consumer<KafkaOffsetFW.Builder> mutator) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(DEFAULT_FILTERS);
      }
      assert lastFieldSet == INDEX_PARTITION - 1;
      KafkaOffsetFW.Builder partitionRW = this.partitionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionRW);
      limit(partitionRW.build().limit());
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder partition(KafkaOffsetFW field) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(DEFAULT_FILTERS);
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

    public Builder delta(Consumer<KafkaDeltaFW.Builder> mutator) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_DELTA - 1;
      KafkaDeltaFW.Builder deltaRW = this.deltaRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(deltaRW);
      limit(deltaRW.build().limit());
      lastFieldSet = INDEX_DELTA;
      return this;
    }

    public Builder delta(KafkaDeltaFW field) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_DELTA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_DELTA;
      return this;
    }

    public Builder headers(
        Consumer<Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>> mutator) {
      if (lastFieldSet < INDEX_DELTA) {
        delta(b -> { });
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = this.headersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(headersRW);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headers(Array32FW<KafkaHeaderFW> field) {
      if (lastFieldSet < INDEX_DELTA) {
        delta(b -> { });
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
      if (lastFieldSet < INDEX_DELTA) {
        delta(b -> { });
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
    public Builder set(KafkaFetchDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaFetchDataExFW build() {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
