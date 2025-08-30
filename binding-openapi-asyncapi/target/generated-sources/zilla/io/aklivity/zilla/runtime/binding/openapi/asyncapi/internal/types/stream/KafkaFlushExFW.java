// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaFlushExFW extends Flyweight {
  private static final int FIELD_SIZE_COMPOSITE_ID = BitUtil.SIZE_OF_LONG;

  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_TYPE_ID = BitUtil.SIZE_OF_INT;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int KIND_CONSUMER = 252;

  public static final int FIELD_OFFSET_CONSUMER = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_GROUP = 253;

  public static final int FIELD_OFFSET_GROUP = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_MERGED = 255;

  public static final int FIELD_OFFSET_MERGED = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_FETCH = 1;

  public static final int FIELD_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_PRODUCE = 0;

  public static final int FIELD_OFFSET_PRODUCE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaConsumerFlushExFW consumerRO;

  private KafkaGroupFlushExFW groupRO;

  private KafkaMergedFlushExFW mergedRO;

  private KafkaFetchFlushExFW fetchRO;

  private KafkaProduceFlushExFW produceRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public KafkaConsumerFlushExFW consumer() {
    if (consumerRO == null) {
      consumerRO = new KafkaConsumerFlushExFW();
    }
    return consumerRO;
  }

  public KafkaGroupFlushExFW group() {
    if (groupRO == null) {
      groupRO = new KafkaGroupFlushExFW();
    }
    return groupRO;
  }

  public KafkaMergedFlushExFW merged() {
    if (mergedRO == null) {
      mergedRO = new KafkaMergedFlushExFW();
    }
    return mergedRO;
  }

  public KafkaFetchFlushExFW fetch() {
    if (fetchRO == null) {
      fetchRO = new KafkaFetchFlushExFW();
    }
    return fetchRO;
  }

  public KafkaProduceFlushExFW produce() {
    if (produceRO == null) {
      produceRO = new KafkaProduceFlushExFW();
    }
    return produceRO;
  }

  @Override
  public KafkaFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
      case KIND_GROUP: {
        if (group().tryWrap(buffer, offset + FIELD_OFFSET_GROUP, maxLimit) == null) {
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
  public KafkaFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_CONSUMER: {
        consumer().wrap(buffer, offset + FIELD_OFFSET_CONSUMER, maxLimit);
        break;
      }
      case KIND_GROUP: {
        group().wrap(buffer, offset + FIELD_OFFSET_GROUP, maxLimit);
        break;
      }
      case KIND_MERGED: {
        merged().wrap(buffer, offset + FIELD_OFFSET_MERGED, maxLimit);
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
      case KIND_GROUP: {
        return group().limit();
      }
      case KIND_MERGED: {
        return merged().limit();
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
        return String.format("KAFKA_FLUSH_EX [compositeId=%d, typeId=%d, consumer=%s]", compositeId(), typeId(), consumer());
      }
      case KIND_GROUP: {
        return String.format("KAFKA_FLUSH_EX [compositeId=%d, typeId=%d, group=%s]", compositeId(), typeId(), group());
      }
      case KIND_MERGED: {
        return String.format("KAFKA_FLUSH_EX [compositeId=%d, typeId=%d, merged=%s]", compositeId(), typeId(), merged());
      }
      case KIND_FETCH: {
        return String.format("KAFKA_FLUSH_EX [compositeId=%d, typeId=%d, fetch=%s]", compositeId(), typeId(), fetch());
      }
      case KIND_PRODUCE: {
        return String.format("KAFKA_FLUSH_EX [compositeId=%d, typeId=%d, produce=%s]", compositeId(), typeId(), produce());
      }
      default: {
        return String.format("KAFKA_FLUSH_EX [typeId=%d]", typeId());
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaFlushExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private KafkaConsumerFlushExFW.Builder consumerRW;

    private KafkaGroupFlushExFW.Builder groupRW;

    private KafkaMergedFlushExFW.Builder mergedRW;

    private KafkaFetchFlushExFW.Builder fetchRW;

    private KafkaProduceFlushExFW.Builder produceRW;

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaFlushExFW());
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

    private KafkaConsumerFlushExFW.Builder consumer() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (consumerRW == null) {
        consumerRW = new KafkaConsumerFlushExFW.Builder();
      }
      return consumerRW.wrap(buffer(), offset() + FIELD_OFFSET_CONSUMER, newLimit);
    }

    public Builder consumer(Consumer<KafkaConsumerFlushExFW.Builder> mutator) {
      kind(KIND_CONSUMER);
      KafkaConsumerFlushExFW.Builder consumer = consumer();
      mutator.accept(consumer);
      limit(consumer.build().limit());
      return this;
    }

    public Builder consumer(KafkaConsumerFlushExFW field) {
      kind(KIND_CONSUMER);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaGroupFlushExFW.Builder group() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (groupRW == null) {
        groupRW = new KafkaGroupFlushExFW.Builder();
      }
      return groupRW.wrap(buffer(), offset() + FIELD_OFFSET_GROUP, newLimit);
    }

    public Builder group(Consumer<KafkaGroupFlushExFW.Builder> mutator) {
      kind(KIND_GROUP);
      KafkaGroupFlushExFW.Builder group = group();
      mutator.accept(group);
      limit(group.build().limit());
      return this;
    }

    public Builder group(KafkaGroupFlushExFW field) {
      kind(KIND_GROUP);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMergedFlushExFW.Builder merged() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (mergedRW == null) {
        mergedRW = new KafkaMergedFlushExFW.Builder();
      }
      return mergedRW.wrap(buffer(), offset() + FIELD_OFFSET_MERGED, newLimit);
    }

    public Builder merged(Consumer<KafkaMergedFlushExFW.Builder> mutator) {
      kind(KIND_MERGED);
      KafkaMergedFlushExFW.Builder merged = merged();
      mutator.accept(merged);
      limit(merged.build().limit());
      return this;
    }

    public Builder merged(KafkaMergedFlushExFW field) {
      kind(KIND_MERGED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaFetchFlushExFW.Builder fetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (fetchRW == null) {
        fetchRW = new KafkaFetchFlushExFW.Builder();
      }
      return fetchRW.wrap(buffer(), offset() + FIELD_OFFSET_FETCH, newLimit);
    }

    public Builder fetch(Consumer<KafkaFetchFlushExFW.Builder> mutator) {
      kind(KIND_FETCH);
      KafkaFetchFlushExFW.Builder fetch = fetch();
      mutator.accept(fetch);
      limit(fetch.build().limit());
      return this;
    }

    public Builder fetch(KafkaFetchFlushExFW field) {
      kind(KIND_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaProduceFlushExFW.Builder produce() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (produceRW == null) {
        produceRW = new KafkaProduceFlushExFW.Builder();
      }
      return produceRW.wrap(buffer(), offset() + FIELD_OFFSET_PRODUCE, newLimit);
    }

    public Builder produce(Consumer<KafkaProduceFlushExFW.Builder> mutator) {
      kind(KIND_PRODUCE);
      KafkaProduceFlushExFW.Builder produce = produce();
      mutator.accept(produce);
      limit(produce.build().limit());
      return this;
    }

    public Builder produce(KafkaProduceFlushExFW field) {
      kind(KIND_PRODUCE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    @Override
    public KafkaFlushExFW build() {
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
