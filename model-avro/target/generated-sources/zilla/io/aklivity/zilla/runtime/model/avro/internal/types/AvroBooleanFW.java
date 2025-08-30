// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AvroBooleanFW extends Flyweight {
  public static final int FIELD_OFFSET_VALUE = 0;

  private final OctetsFW valueRO = new OctetsFW();

  public OctetsFW value() {
    return valueRO;
  }

  @Override
  public AvroBooleanFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    valueRO.wrap(buffer, offset + FIELD_OFFSET_VALUE, offset + FIELD_OFFSET_VALUE + 1);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public AvroBooleanFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_VALUE + 1;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, offset + FIELD_OFFSET_VALUE, limit)) {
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
    return String.format("AVRO_BOOLEAN [value=%s]", value());
  }

  public static final class Builder extends Flyweight.Builder<AvroBooleanFW> {
    private static final int INDEX_VALUE = 0;

    private static final int FIELD_COUNT = 1;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new AvroBooleanFW());
    }

    private OctetsFW.Builder value() {
      assert lastFieldSet == INDEX_VALUE - 1;
      int newLimit = limit() + 1;
      checkLimit(newLimit, maxLimit());
      return valueRW.wrap(buffer(), limit(), newLimit);
    }

    public Builder value(OctetsFW value) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(value);
      int expectedLimit = valueRW.maxLimit();
      int actualLimit = valueRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"value\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(valueRW.maxLimit());
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int expectedLimit = valueRW.maxLimit();
      int actualLimit = valueRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"value\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(valueRW.maxLimit());
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      int fieldSize = valueRW.maxLimit() - limit();
      if (length != fieldSize) {
        throw new IllegalArgumentException(String.format("Invalid length %d for field \"value\", expected %d", length, fieldSize));
      }
      valueRW.set(buffer, offset, length);
      limit(valueRW.build().limit());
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
    public Builder set(AvroBooleanFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public AvroBooleanFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
