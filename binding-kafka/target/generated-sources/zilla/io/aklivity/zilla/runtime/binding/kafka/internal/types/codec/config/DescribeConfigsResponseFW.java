// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.config;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class DescribeConfigsResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_RESOURCE_COUNT = FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;

  private static final int FIELD_SIZE_RESOURCE_COUNT = 4;

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public int resourceCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_RESOURCE_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public DescribeConfigsResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public DescribeConfigsResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_RESOURCE_COUNT + FIELD_SIZE_RESOURCE_COUNT;
  }

  @Override
  public String toString() {
    return String.format("DESCRIBE_CONFIGS_RESPONSE [correlationId=%d, throttleTimeMillis=%d, resourceCount=%d]", correlationId(), throttleTimeMillis(), resourceCount());
  }

  public static final class Builder extends Flyweight.Builder<DescribeConfigsResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_THROTTLE_TIME_MILLIS = 1;

    private static final int INDEX_RESOURCE_COUNT = 2;

    private static final int FIELD_COUNT = 3;

    private int lastFieldSet = -1;

    public Builder() {
      super(new DescribeConfigsResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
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

    public Builder resourceCount(int value) {
      assert lastFieldSet == INDEX_RESOURCE_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_RESOURCE_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_RESOURCE_COUNT;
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
    public Builder set(DescribeConfigsResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public DescribeConfigsResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
