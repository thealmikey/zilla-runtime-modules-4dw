// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedDataExFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_FETCH = 1;

  public static final int FIELD_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_PRODUCE = 0;

  public static final int FIELD_OFFSET_PRODUCE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaMergedFetchDataExFW fetchRO;

  private KafkaMergedProduceDataExFW produceRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public KafkaMergedFetchDataExFW fetch() {
    if (fetchRO == null) {
      fetchRO = new KafkaMergedFetchDataExFW();
    }
    return fetchRO;
  }

  public KafkaMergedProduceDataExFW produce() {
    if (produceRO == null) {
      produceRO = new KafkaMergedProduceDataExFW();
    }
    return produceRO;
  }

  @Override
  public KafkaMergedDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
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
  public KafkaMergedDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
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
      case KIND_FETCH: {
        return fetch().limit();
      }
      case KIND_PRODUCE: {
        return produce().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_FETCH: {
        return String.format("KAFKA_MERGED_DATA_EX [fetch=%s]", fetch());
      }
      case KIND_PRODUCE: {
        return String.format("KAFKA_MERGED_DATA_EX [produce=%s]", produce());
      }
      default: {
        return String.format("KAFKA_MERGED_DATA_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedDataExFW> {
    private KafkaMergedFetchDataExFW.Builder fetchRW;

    private KafkaMergedProduceDataExFW.Builder produceRW;

    public Builder() {
      super(new KafkaMergedDataExFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaMergedFetchDataExFW.Builder fetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (fetchRW == null) {
        fetchRW = new KafkaMergedFetchDataExFW.Builder();
      }
      return fetchRW.wrap(buffer(), offset() + FIELD_OFFSET_FETCH, newLimit);
    }

    public Builder fetch(Consumer<KafkaMergedFetchDataExFW.Builder> mutator) {
      kind(KIND_FETCH);
      KafkaMergedFetchDataExFW.Builder fetch = fetch();
      mutator.accept(fetch);
      limit(fetch.build().limit());
      return this;
    }

    public Builder fetch(KafkaMergedFetchDataExFW field) {
      kind(KIND_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMergedProduceDataExFW.Builder produce() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (produceRW == null) {
        produceRW = new KafkaMergedProduceDataExFW.Builder();
      }
      return produceRW.wrap(buffer(), offset() + FIELD_OFFSET_PRODUCE, newLimit);
    }

    public Builder produce(Consumer<KafkaMergedProduceDataExFW.Builder> mutator) {
      kind(KIND_PRODUCE);
      KafkaMergedProduceDataExFW.Builder produce = produce();
      mutator.accept(produce);
      limit(produce.build().limit());
      return this;
    }

    public Builder produce(KafkaMergedProduceDataExFW field) {
      kind(KIND_PRODUCE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
