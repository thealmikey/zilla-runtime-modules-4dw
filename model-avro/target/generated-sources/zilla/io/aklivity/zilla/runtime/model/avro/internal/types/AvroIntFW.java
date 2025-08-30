// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AvroIntFW extends Flyweight {
  public static final int FIELD_OFFSET_VALUE = 0;

  private final Varint32FW valueRO = new Varint32FW();

  public int value() {
    return valueRO.value();
  }

  @Override
  public AvroIntFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    valueRO.wrap(buffer, offset + FIELD_OFFSET_VALUE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public AvroIntFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == valueRO.tryWrap(buffer, offset + FIELD_OFFSET_VALUE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueRO.limit();
  }

  @Override
  public String toString() {
    return String.format("AVRO_INT [value=%s]", value());
  }

  public static final class Builder extends Flyweight.Builder<AvroIntFW> {
    private static final int INDEX_VALUE = 0;

    private static final int FIELD_COUNT = 1;

    private final Varint32FW.Builder valueRW = new Varint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new AvroIntFW());
    }

    public Builder value(int value) {
      assert lastFieldSet == INDEX_VALUE - 1;
      Varint32FW.Builder valueRW = this.valueRW.wrap(buffer(), limit(), maxLimit());
      valueRW.set(value);
      limit(valueRW.build().limit());
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Varint32FW field) {
      assert lastFieldSet == INDEX_VALUE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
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
    public Builder set(AvroIntFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public AvroIntFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
