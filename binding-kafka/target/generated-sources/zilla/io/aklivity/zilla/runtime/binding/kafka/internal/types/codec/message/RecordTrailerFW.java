// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.message;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varint32FW;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class RecordTrailerFW extends Flyweight {
  public static final int FIELD_OFFSET_HEADER_COUNT = 0;

  private final Varint32FW headerCountRO = new Varint32FW();

  public int headerCount() {
    return headerCountRO.value();
  }

  @Override
  public RecordTrailerFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    headerCountRO.wrap(buffer, offset + FIELD_OFFSET_HEADER_COUNT, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public RecordTrailerFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == headerCountRO.tryWrap(buffer, offset + FIELD_OFFSET_HEADER_COUNT, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return headerCountRO.limit();
  }

  @Override
  public String toString() {
    return String.format("RECORD_TRAILER [headerCount=%s]", headerCount());
  }

  public static final class Builder extends Flyweight.Builder<RecordTrailerFW> {
    private static final int INDEX_HEADER_COUNT = 0;

    private static final int FIELD_COUNT = 1;

    private final Varint32FW.Builder headerCountRW = new Varint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new RecordTrailerFW());
    }

    public Builder headerCount(int value) {
      assert lastFieldSet == INDEX_HEADER_COUNT - 1;
      Varint32FW.Builder headerCountRW = this.headerCountRW.wrap(buffer(), limit(), maxLimit());
      headerCountRW.set(value);
      limit(headerCountRW.build().limit());
      lastFieldSet = INDEX_HEADER_COUNT;
      return this;
    }

    public Builder headerCount(Varint32FW field) {
      assert lastFieldSet == INDEX_HEADER_COUNT - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HEADER_COUNT;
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
    public Builder set(RecordTrailerFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public RecordTrailerFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
