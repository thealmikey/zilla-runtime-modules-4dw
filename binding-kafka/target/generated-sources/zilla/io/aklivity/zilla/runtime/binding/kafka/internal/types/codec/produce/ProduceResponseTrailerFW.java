// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProduceResponseTrailerFW extends Flyweight {
  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = 0;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ProduceResponseTrailerFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProduceResponseTrailerFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;
  }

  @Override
  public String toString() {
    return String.format("PRODUCE_RESPONSE_TRAILER [throttleTimeMillis=%d]", throttleTimeMillis());
  }

  public static final class Builder extends Flyweight.Builder<ProduceResponseTrailerFW> {
    private static final int INDEX_THROTTLE_TIME_MILLIS = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProduceResponseTrailerFW());
    }

    public Builder throttleTimeMillis(int value) {
      assert lastFieldSet == INDEX_THROTTLE_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE_TIME_MILLIS;
      limit(newLimit);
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
    public Builder set(ProduceResponseTrailerFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProduceResponseTrailerFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
