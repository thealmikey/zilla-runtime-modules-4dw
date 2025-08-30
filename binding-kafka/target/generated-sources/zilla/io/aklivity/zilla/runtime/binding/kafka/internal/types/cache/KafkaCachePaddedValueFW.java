// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.cache;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCachePaddedValueFW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 4;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  public static final int FIELD_OFFSET_PADDING_LEN = 0;

  private static final int FIELD_SIZE_PADDING_LEN = 4;

  public static final int FIELD_OFFSET_PADDING = FIELD_OFFSET_PADDING_LEN + FIELD_SIZE_PADDING_LEN;

  private OctetsFW valueRO = new OctetsFW();

  private final OctetsFW paddingRO = new OctetsFW();

  public int length() {
    return buffer().getInt(offset() + FIELD_OFFSET_LENGTH);
  }

  public OctetsFW value() {
    return length() == -1 ? null : valueRO;
  }

  public long paddingLen() {
    return (long)(buffer().getInt(valueRO.limit() + FIELD_OFFSET_PADDING_LEN) & 0xFFFF_FFFFL);
  }

  public OctetsFW padding() {
    return paddingRO;
  }

  @Override
  public KafkaCachePaddedValueFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    valueRO.wrap(buffer, offset + FIELD_OFFSET_VALUE, offset + FIELD_OFFSET_VALUE + ((int) length() == -1 ? 0 : (int) length()));
    paddingRO.wrap(buffer, valueRO.limit() + FIELD_OFFSET_PADDING, valueRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCachePaddedValueFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_VALUE + ((int) length() == -1 ? 0 : (int) length());
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, offset + FIELD_OFFSET_VALUE, limit)) {
      return null;
    }
    limit = valueRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen();
    if (limit > maxLimit || null == paddingRO.tryWrap(buffer, valueRO.limit() + FIELD_OFFSET_PADDING, limit)) {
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
    return String.format("KAFKA_CACHE_PADDED_VALUE [length=%d, value=%s, paddingLen=%d, padding=%s]", length(), value(), paddingLen(), padding());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCachePaddedValueFW> {
    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_VALUE = 0;

    public static final long DEFAULT_PADDING_LEN = 0;

    private static final int INDEX_PADDING = 1;

    private static final int FIELD_COUNT = 2;

    private int dynamicOffsetLength;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int dynamicOffsetPaddingLen;

    private final OctetsFW.Builder paddingRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCachePaddedValueFW());
    }

    private Builder length(int value) {
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      length(DEFAULT_LENGTH);
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder valueRW = value();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        valueRW.set(value);
        newLimit = valueRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    private Builder paddingLen(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"paddingLen\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"paddingLen\"", value));
      }
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetLength);
        length(-1);
        limit(limit);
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
      dynamicOffsetLength = -1;
      dynamicOffsetPaddingLen = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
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
    public Builder set(KafkaCachePaddedValueFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCachePaddedValueFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
