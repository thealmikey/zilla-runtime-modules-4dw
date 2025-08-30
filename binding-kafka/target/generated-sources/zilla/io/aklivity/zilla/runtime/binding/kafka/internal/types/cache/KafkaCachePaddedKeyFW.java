// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.cache;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.KafkaKeyFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCachePaddedKeyFW extends Flyweight {
  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_PADDING_LEN = 0;

  private static final int FIELD_SIZE_PADDING_LEN = 4;

  public static final int FIELD_OFFSET_PADDING = FIELD_OFFSET_PADDING_LEN + FIELD_SIZE_PADDING_LEN;

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  private final OctetsFW paddingRO = new OctetsFW();

  public KafkaKeyFW key() {
    return keyRO;
  }

  public long paddingLen() {
    return (long)(buffer().getInt(keyRO.limit() + FIELD_OFFSET_PADDING_LEN) & 0xFFFF_FFFFL);
  }

  public OctetsFW padding() {
    return paddingRO;
  }

  @Override
  public KafkaCachePaddedKeyFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    keyRO.wrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit);
    paddingRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_PADDING, keyRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCachePaddedKeyFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    int limit;
    limit = keyRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen();
    if (limit > maxLimit || null == paddingRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_PADDING, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return paddingRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CACHE_PADDED_KEY [key=%s, paddingLen=%d, padding=%s]", key(), paddingLen(), padding());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCachePaddedKeyFW> {
    private static final int INDEX_KEY = 0;

    public static final long DEFAULT_PADDING_LEN = 0;

    private static final int INDEX_PADDING = 1;

    private static final int FIELD_COUNT = 2;

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private int dynamicOffsetPaddingLen;

    private final OctetsFW.Builder paddingRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCachePaddedKeyFW());
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      assert lastFieldSet == INDEX_KEY - 1;
      KafkaKeyFW.Builder keyRW = this.keyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(keyRW);
      limit(keyRW.build().limit());
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      assert lastFieldSet == INDEX_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    private Builder paddingLen(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"paddingLen\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"paddingLen\"", value));
      }
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      int newLimit = limit() + FIELD_SIZE_PADDING_LEN;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      dynamicOffsetPaddingLen = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder padding() {
      paddingLen(DEFAULT_PADDING_LEN);
      assert lastFieldSet == INDEX_PADDING - 1;
      return paddingRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder padding(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder paddingRW = padding();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"padding\" that does not default to null");
      }
      paddingRW.set(value);
      newLimit = paddingRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    public Builder padding(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder paddingRW = padding();
      mutator.accept(paddingRW);
      int newLimit = paddingRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    public Builder padding(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder paddingRW = padding();
      paddingRW.set(buffer, offset, length);
      int newLimit = paddingRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetPaddingLen = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetPaddingLen = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(KafkaCachePaddedKeyFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCachePaddedKeyFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
