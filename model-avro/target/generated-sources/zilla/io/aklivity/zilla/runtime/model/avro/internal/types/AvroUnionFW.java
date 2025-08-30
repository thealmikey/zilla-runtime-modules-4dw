// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AvroUnionFW extends Flyweight {
  public static final int FIELD_OFFSET_INDEX = 0;

  private final Varint32FW indexRO = new Varint32FW();

  public int index() {
    return indexRO.value();
  }

  @Override
  public AvroUnionFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    indexRO.wrap(buffer, offset + FIELD_OFFSET_INDEX, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public AvroUnionFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == indexRO.tryWrap(buffer, offset + FIELD_OFFSET_INDEX, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return indexRO.limit();
  }

  @Override
  public String toString() {
    return String.format("AVRO_UNION [index=%s]", index());
  }

  public static final class Builder extends Flyweight.Builder<AvroUnionFW> {
    private static final int INDEX_INDEX = 0;

    private static final int FIELD_COUNT = 1;

    private final Varint32FW.Builder indexRW = new Varint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new AvroUnionFW());
    }

    public Builder index(int value) {
      assert lastFieldSet == INDEX_INDEX - 1;
      Varint32FW.Builder indexRW = this.indexRW.wrap(buffer(), limit(), maxLimit());
      indexRW.set(value);
      limit(indexRW.build().limit());
      lastFieldSet = INDEX_INDEX;
      return this;
    }

    public Builder index(Varint32FW field) {
      assert lastFieldSet == INDEX_INDEX - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_INDEX;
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
    public Builder set(AvroUnionFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public AvroUnionFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
