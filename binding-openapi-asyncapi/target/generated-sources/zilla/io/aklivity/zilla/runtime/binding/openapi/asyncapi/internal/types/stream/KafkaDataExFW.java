// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDataExFW extends Flyweight {
  private static final int FIELD_SIZE_COMPOSITE_ID = BitUtil.SIZE_OF_LONG;

  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_TYPE_ID = BitUtil.SIZE_OF_INT;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int KIND_CONSUMER = 252;

  public static final int FIELD_OFFSET_CONSUMER = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_MERGED = 255;

  public static final int FIELD_OFFSET_MERGED = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_META = 3;

  public static final int FIELD_OFFSET_META = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_OFFSET_COMMIT = 8;

  public static final int FIELD_OFFSET_OFFSET_COMMIT = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_OFFSET_FETCH = 9;

  public static final int FIELD_OFFSET_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_DESCRIBE = 32;

  public static final int FIELD_OFFSET_DESCRIBE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_FETCH = 1;

  public static final int FIELD_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_PRODUCE = 0;

  public static final int FIELD_OFFSET_PRODUCE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaConsumerDataExFW consumerRO;

  private KafkaMergedDataExFW mergedRO;

  private KafkaMetaDataExFW metaRO;

  private KafkaOffsetCommitDataExFW offsetCommitRO;

  private KafkaOffsetFetchDataExFW offsetFetchRO;

  private KafkaDescribeDataExFW describeRO;

  private KafkaFetchDataExFW fetchRO;

  private KafkaProduceDataExFW produceRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public KafkaConsumerDataExFW consumer() {
    if (consumerRO == null) {
      consumerRO = new KafkaConsumerDataExFW();
    }
    return consumerRO;
  }

  public KafkaMergedDataExFW merged() {
    if (mergedRO == null) {
      mergedRO = new KafkaMergedDataExFW();
    }
    return mergedRO;
  }

  public KafkaMetaDataExFW meta() {
    if (metaRO == null) {
      metaRO = new KafkaMetaDataExFW();
    }
    return metaRO;
  }

  public KafkaOffsetCommitDataExFW offsetCommit() {
    if (offsetCommitRO == null) {
      offsetCommitRO = new KafkaOffsetCommitDataExFW();
    }
    return offsetCommitRO;
  }

  public KafkaOffsetFetchDataExFW offsetFetch() {
    if (offsetFetchRO == null) {
      offsetFetchRO = new KafkaOffsetFetchDataExFW();
    }
    return offsetFetchRO;
  }

  public KafkaDescribeDataExFW describe() {
    if (describeRO == null) {
      describeRO = new KafkaDescribeDataExFW();
    }
    return describeRO;
  }

  public KafkaFetchDataExFW fetch() {
    if (fetchRO == null) {
      fetchRO = new KafkaFetchDataExFW();
    }
    return fetchRO;
  }

  public KafkaProduceDataExFW produce() {
    if (produceRO == null) {
      produceRO = new KafkaProduceDataExFW();
    }
    return produceRO;
  }

  @Override
  public KafkaDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_CONSUMER: {
        if (consumer().tryWrap(buffer, offset + FIELD_OFFSET_CONSUMER, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_MERGED: {
        if (merged().tryWrap(buffer, offset + FIELD_OFFSET_MERGED, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_META: {
        if (meta().tryWrap(buffer, offset + FIELD_OFFSET_META, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_OFFSET_COMMIT: {
        if (offsetCommit().tryWrap(buffer, offset + FIELD_OFFSET_OFFSET_COMMIT, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_OFFSET_FETCH: {
        if (offsetFetch().tryWrap(buffer, offset + FIELD_OFFSET_OFFSET_FETCH, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_DESCRIBE: {
        if (describe().tryWrap(buffer, offset + FIELD_OFFSET_DESCRIBE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_FETCH: {
        if (fetch().tryWrap(buffer, offset + FIELD_OFFSET_FETCH, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_PRODUCE: {
        if (produce().tryWrap(buffer, offset + FIELD_OFFSET_PRODUCE, maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public KafkaDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_CONSUMER: {
        consumer().wrap(buffer, offset + FIELD_OFFSET_CONSUMER, maxLimit);
        break;
      }
      case KIND_MERGED: {
        merged().wrap(buffer, offset + FIELD_OFFSET_MERGED, maxLimit);
        break;
      }
      case KIND_META: {
        meta().wrap(buffer, offset + FIELD_OFFSET_META, maxLimit);
        break;
      }
      case KIND_OFFSET_COMMIT: {
        offsetCommit().wrap(buffer, offset + FIELD_OFFSET_OFFSET_COMMIT, maxLimit);
        break;
      }
      case KIND_OFFSET_FETCH: {
        offsetFetch().wrap(buffer, offset + FIELD_OFFSET_OFFSET_FETCH, maxLimit);
        break;
      }
      case KIND_DESCRIBE: {
        describe().wrap(buffer, offset + FIELD_OFFSET_DESCRIBE, maxLimit);
        break;
      }
      case KIND_FETCH: {
        fetch().wrap(buffer, offset + FIELD_OFFSET_FETCH, maxLimit);
        break;
      }
      case KIND_PRODUCE: {
        produce().wrap(buffer, offset + FIELD_OFFSET_PRODUCE, maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case KIND_CONSUMER: {
        return consumer().limit();
      }
      case KIND_MERGED: {
        return merged().limit();
      }
      case KIND_META: {
        return meta().limit();
      }
      case KIND_OFFSET_COMMIT: {
        return offsetCommit().limit();
      }
      case KIND_OFFSET_FETCH: {
        return offsetFetch().limit();
      }
      case KIND_DESCRIBE: {
        return describe().limit();
      }
      case KIND_FETCH: {
        return fetch().limit();
      }
      case KIND_PRODUCE: {
        return produce().limit();
      }
      default: {
        return offset() + FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_CONSUMER: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, consumer=%s]", compositeId(), typeId(), consumer());
      }
      case KIND_MERGED: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, merged=%s]", compositeId(), typeId(), merged());
      }
      case KIND_META: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, meta=%s]", compositeId(), typeId(), meta());
      }
      case KIND_OFFSET_COMMIT: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, offsetCommit=%s]", compositeId(), typeId(), offsetCommit());
      }
      case KIND_OFFSET_FETCH: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, offsetFetch=%s]", compositeId(), typeId(), offsetFetch());
      }
      case KIND_DESCRIBE: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, describe=%s]", compositeId(), typeId(), describe());
      }
      case KIND_FETCH: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, fetch=%s]", compositeId(), typeId(), fetch());
      }
      case KIND_PRODUCE: {
        return String.format("KAFKA_DATA_EX [compositeId=%d, typeId=%d, produce=%s]", compositeId(), typeId(), produce());
      }
      default: {
        return String.format("KAFKA_DATA_EX [typeId=%d]", typeId());
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaDataExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private KafkaConsumerDataExFW.Builder consumerRW;

    private KafkaMergedDataExFW.Builder mergedRW;

    private KafkaMetaDataExFW.Builder metaRW;

    private KafkaOffsetCommitDataExFW.Builder offsetCommitRW;

    private KafkaOffsetFetchDataExFW.Builder offsetFetchRW;

    private KafkaDescribeDataExFW.Builder describeRW;

    private KafkaFetchDataExFW.Builder fetchRW;

    private KafkaProduceDataExFW.Builder produceRW;

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDataExFW());
    }

    public Builder compositeId(long value) {
      assert lastFieldSet == INDEX_COMPOSITE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_COMPOSITE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_COMPOSITE_ID;
      limit(newLimit);
      return this;
    }

    public Builder typeId(int value) {
      if (lastFieldSet < INDEX_COMPOSITE_ID) {
        compositeId(DEFAULT_COMPOSITE_ID);
      }
      assert lastFieldSet == INDEX_TYPE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TYPE_ID;
      limit(newLimit);
      return this;
    }

    public Builder kind(int value) {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaConsumerDataExFW.Builder consumer() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (consumerRW == null) {
        consumerRW = new KafkaConsumerDataExFW.Builder();
      }
      return consumerRW.wrap(buffer(), offset() + FIELD_OFFSET_CONSUMER, newLimit);
    }

    public Builder consumer(Consumer<KafkaConsumerDataExFW.Builder> mutator) {
      kind(KIND_CONSUMER);
      KafkaConsumerDataExFW.Builder consumer = consumer();
      mutator.accept(consumer);
      limit(consumer.build().limit());
      return this;
    }

    public Builder consumer(KafkaConsumerDataExFW field) {
      kind(KIND_CONSUMER);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMergedDataExFW.Builder merged() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (mergedRW == null) {
        mergedRW = new KafkaMergedDataExFW.Builder();
      }
      return mergedRW.wrap(buffer(), offset() + FIELD_OFFSET_MERGED, newLimit);
    }

    public Builder merged(Consumer<KafkaMergedDataExFW.Builder> mutator) {
      kind(KIND_MERGED);
      KafkaMergedDataExFW.Builder merged = merged();
      mutator.accept(merged);
      limit(merged.build().limit());
      return this;
    }

    public Builder merged(KafkaMergedDataExFW field) {
      kind(KIND_MERGED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMetaDataExFW.Builder meta() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (metaRW == null) {
        metaRW = new KafkaMetaDataExFW.Builder();
      }
      return metaRW.wrap(buffer(), offset() + FIELD_OFFSET_META, newLimit);
    }

    public Builder meta(Consumer<KafkaMetaDataExFW.Builder> mutator) {
      kind(KIND_META);
      KafkaMetaDataExFW.Builder meta = meta();
      mutator.accept(meta);
      limit(meta.build().limit());
      return this;
    }

    public Builder meta(KafkaMetaDataExFW field) {
      kind(KIND_META);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaOffsetCommitDataExFW.Builder offsetCommit() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (offsetCommitRW == null) {
        offsetCommitRW = new KafkaOffsetCommitDataExFW.Builder();
      }
      return offsetCommitRW.wrap(buffer(), offset() + FIELD_OFFSET_OFFSET_COMMIT, newLimit);
    }

    public Builder offsetCommit(Consumer<KafkaOffsetCommitDataExFW.Builder> mutator) {
      kind(KIND_OFFSET_COMMIT);
      KafkaOffsetCommitDataExFW.Builder offsetCommit = offsetCommit();
      mutator.accept(offsetCommit);
      limit(offsetCommit.build().limit());
      return this;
    }

    public Builder offsetCommit(KafkaOffsetCommitDataExFW field) {
      kind(KIND_OFFSET_COMMIT);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaOffsetFetchDataExFW.Builder offsetFetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (offsetFetchRW == null) {
        offsetFetchRW = new KafkaOffsetFetchDataExFW.Builder();
      }
      return offsetFetchRW.wrap(buffer(), offset() + FIELD_OFFSET_OFFSET_FETCH, newLimit);
    }

    public Builder offsetFetch(Consumer<KafkaOffsetFetchDataExFW.Builder> mutator) {
      kind(KIND_OFFSET_FETCH);
      KafkaOffsetFetchDataExFW.Builder offsetFetch = offsetFetch();
      mutator.accept(offsetFetch);
      limit(offsetFetch.build().limit());
      return this;
    }

    public Builder offsetFetch(KafkaOffsetFetchDataExFW field) {
      kind(KIND_OFFSET_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaDescribeDataExFW.Builder describe() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (describeRW == null) {
        describeRW = new KafkaDescribeDataExFW.Builder();
      }
      return describeRW.wrap(buffer(), offset() + FIELD_OFFSET_DESCRIBE, newLimit);
    }

    public Builder describe(Consumer<KafkaDescribeDataExFW.Builder> mutator) {
      kind(KIND_DESCRIBE);
      KafkaDescribeDataExFW.Builder describe = describe();
      mutator.accept(describe);
      limit(describe.build().limit());
      return this;
    }

    public Builder describe(KafkaDescribeDataExFW field) {
      kind(KIND_DESCRIBE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaFetchDataExFW.Builder fetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (fetchRW == null) {
        fetchRW = new KafkaFetchDataExFW.Builder();
      }
      return fetchRW.wrap(buffer(), offset() + FIELD_OFFSET_FETCH, newLimit);
    }

    public Builder fetch(Consumer<KafkaFetchDataExFW.Builder> mutator) {
      kind(KIND_FETCH);
      KafkaFetchDataExFW.Builder fetch = fetch();
      mutator.accept(fetch);
      limit(fetch.build().limit());
      return this;
    }

    public Builder fetch(KafkaFetchDataExFW field) {
      kind(KIND_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaProduceDataExFW.Builder produce() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (produceRW == null) {
        produceRW = new KafkaProduceDataExFW.Builder();
      }
      return produceRW.wrap(buffer(), offset() + FIELD_OFFSET_PRODUCE, newLimit);
    }

    public Builder produce(Consumer<KafkaProduceDataExFW.Builder> mutator) {
      kind(KIND_PRODUCE);
      KafkaProduceDataExFW.Builder produce = produce();
      mutator.accept(produce);
      limit(produce.build().limit());
      return this;
    }

    public Builder produce(KafkaProduceDataExFW field) {
      kind(KIND_PRODUCE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    @Override
    public KafkaDataExFW build() {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      return super.build();
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      return this;
    }
  }
}
