// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class WindowFW extends Flyweight {
  public static final int FIELD_OFFSET_ORIGIN_ID = 0;

  private static final int FIELD_SIZE_ORIGIN_ID = 8;

  public static final int FIELD_OFFSET_ROUTED_ID = FIELD_OFFSET_ORIGIN_ID + FIELD_SIZE_ORIGIN_ID;

  private static final int FIELD_SIZE_ROUTED_ID = 8;

  public static final int FIELD_OFFSET_STREAM_ID = FIELD_OFFSET_ROUTED_ID + FIELD_SIZE_ROUTED_ID;

  private static final int FIELD_SIZE_STREAM_ID = 8;

  public static final int FIELD_OFFSET_SEQUENCE = FIELD_OFFSET_STREAM_ID + FIELD_SIZE_STREAM_ID;

  private static final int FIELD_SIZE_SEQUENCE = 8;

  public static final int FIELD_OFFSET_ACKNOWLEDGE = FIELD_OFFSET_SEQUENCE + FIELD_SIZE_SEQUENCE;

  private static final int FIELD_SIZE_ACKNOWLEDGE = 8;

  public static final int FIELD_OFFSET_MAXIMUM = FIELD_OFFSET_ACKNOWLEDGE + FIELD_SIZE_ACKNOWLEDGE;

  private static final int FIELD_SIZE_MAXIMUM = 4;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_MAXIMUM + FIELD_SIZE_MAXIMUM;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_TRACE_ID = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  private static final int FIELD_SIZE_TRACE_ID = 8;

  public static final int FIELD_OFFSET_AUTHORIZATION = FIELD_OFFSET_TRACE_ID + FIELD_SIZE_TRACE_ID;

  private static final int FIELD_SIZE_AUTHORIZATION = 8;

  public static final int FIELD_OFFSET_BUDGET_ID = FIELD_OFFSET_AUTHORIZATION + FIELD_SIZE_AUTHORIZATION;

  private static final int FIELD_SIZE_BUDGET_ID = 8;

  public static final int FIELD_OFFSET_PADDING = FIELD_OFFSET_BUDGET_ID + FIELD_SIZE_BUDGET_ID;

  private static final int FIELD_SIZE_PADDING = 4;

  public static final int FIELD_OFFSET_MINIMUM = FIELD_OFFSET_PADDING + FIELD_SIZE_PADDING;

  private static final int FIELD_SIZE_MINIMUM = 4;

  public static final int FIELD_OFFSET_CAPABILITIES = FIELD_OFFSET_MINIMUM + FIELD_SIZE_MINIMUM;

  private static final int FIELD_SIZE_CAPABILITIES = 1;

  public static final int TYPE_ID = 0x40000002;

  public long originId() {
    return buffer().getLong(offset() + FIELD_OFFSET_ORIGIN_ID);
  }

  public long routedId() {
    return buffer().getLong(offset() + FIELD_OFFSET_ROUTED_ID);
  }

  public long streamId() {
    return buffer().getLong(offset() + FIELD_OFFSET_STREAM_ID);
  }

  public long sequence() {
    return buffer().getLong(offset() + FIELD_OFFSET_SEQUENCE);
  }

  public long acknowledge() {
    return buffer().getLong(offset() + FIELD_OFFSET_ACKNOWLEDGE);
  }

  public int maximum() {
    return buffer().getInt(offset() + FIELD_OFFSET_MAXIMUM);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
  }

  public long traceId() {
    return buffer().getLong(offset() + FIELD_OFFSET_TRACE_ID);
  }

  public long authorization() {
    return buffer().getLong(offset() + FIELD_OFFSET_AUTHORIZATION);
  }

  public long budgetId() {
    return buffer().getLong(offset() + FIELD_OFFSET_BUDGET_ID);
  }

  public int padding() {
    return buffer().getInt(offset() + FIELD_OFFSET_PADDING);
  }

  public int minimum() {
    return buffer().getInt(offset() + FIELD_OFFSET_MINIMUM);
  }

  public int capabilities() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_CAPABILITIES) & 0xFF);
  }

  public int typeId() {
    return TYPE_ID;
  }

  @Override
  public WindowFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public WindowFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_CAPABILITIES + FIELD_SIZE_CAPABILITIES;
  }

  @Override
  public String toString() {
    return String.format("WINDOW [originId=%d, routedId=%d, streamId=%d, sequence=%d, acknowledge=%d, maximum=%d, timestamp=%d, traceId=%d, authorization=%d, budgetId=%d, padding=%d, minimum=%d, capabilities=%d]", originId(), routedId(), streamId(), sequence(), acknowledge(), maximum(), timestamp(), traceId(), authorization(), budgetId(), padding(), minimum(), capabilities());
  }

  public static final class Builder extends Flyweight.Builder<WindowFW> {
    private static final int INDEX_ORIGIN_ID = 0;

    private static final int INDEX_ROUTED_ID = 1;

    private static final int INDEX_STREAM_ID = 2;

    private static final int INDEX_SEQUENCE = 3;

    private static final int INDEX_ACKNOWLEDGE = 4;

    private static final int INDEX_MAXIMUM = 5;

    private static final int INDEX_TIMESTAMP = 6;

    public static final long DEFAULT_TIMESTAMP = 0;

    private static final int INDEX_TRACE_ID = 7;

    public static final long DEFAULT_TRACE_ID = 0;

    private static final int INDEX_AUTHORIZATION = 8;

    public static final long DEFAULT_AUTHORIZATION = 0;

    private static final int INDEX_BUDGET_ID = 9;

    private static final int INDEX_PADDING = 10;

    private static final int INDEX_MINIMUM = 11;

    public static final int DEFAULT_MINIMUM = 0;

    private static final int INDEX_CAPABILITIES = 12;

    public static final int DEFAULT_CAPABILITIES = 0;

    private static final int FIELD_COUNT = 13;

    private int lastFieldSet = -1;

    public Builder() {
      super(new WindowFW());
    }

    public Builder originId(long value) {
      assert lastFieldSet == INDEX_ORIGIN_ID - 1;
      int newLimit = limit() + FIELD_SIZE_ORIGIN_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ORIGIN_ID;
      limit(newLimit);
      return this;
    }

    public Builder routedId(long value) {
      assert lastFieldSet == INDEX_ROUTED_ID - 1;
      int newLimit = limit() + FIELD_SIZE_ROUTED_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ROUTED_ID;
      limit(newLimit);
      return this;
    }

    public Builder streamId(long value) {
      assert lastFieldSet == INDEX_STREAM_ID - 1;
      int newLimit = limit() + FIELD_SIZE_STREAM_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_STREAM_ID;
      limit(newLimit);
      return this;
    }

    public Builder sequence(long value) {
      assert lastFieldSet == INDEX_SEQUENCE - 1;
      int newLimit = limit() + FIELD_SIZE_SEQUENCE;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_SEQUENCE;
      limit(newLimit);
      return this;
    }

    public Builder acknowledge(long value) {
      assert lastFieldSet == INDEX_ACKNOWLEDGE - 1;
      int newLimit = limit() + FIELD_SIZE_ACKNOWLEDGE;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ACKNOWLEDGE;
      limit(newLimit);
      return this;
    }

    public Builder maximum(int value) {
      assert lastFieldSet == INDEX_MAXIMUM - 1;
      int newLimit = limit() + FIELD_SIZE_MAXIMUM;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_MAXIMUM;
      limit(newLimit);
      return this;
    }

    public Builder timestamp(long value) {
      assert lastFieldSet == INDEX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder traceId(long value) {
      if (lastFieldSet < INDEX_TIMESTAMP) {
        timestamp(DEFAULT_TIMESTAMP);
      }
      assert lastFieldSet == INDEX_TRACE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TRACE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TRACE_ID;
      limit(newLimit);
      return this;
    }

    public Builder authorization(long value) {
      if (lastFieldSet < INDEX_TRACE_ID) {
        traceId(DEFAULT_TRACE_ID);
      }
      assert lastFieldSet == INDEX_AUTHORIZATION - 1;
      int newLimit = limit() + FIELD_SIZE_AUTHORIZATION;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_AUTHORIZATION;
      limit(newLimit);
      return this;
    }

    public Builder budgetId(long value) {
      if (lastFieldSet < INDEX_AUTHORIZATION) {
        authorization(DEFAULT_AUTHORIZATION);
      }
      assert lastFieldSet == INDEX_BUDGET_ID - 1;
      int newLimit = limit() + FIELD_SIZE_BUDGET_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_BUDGET_ID;
      limit(newLimit);
      return this;
    }

    public Builder padding(int value) {
      assert lastFieldSet == INDEX_PADDING - 1;
      int newLimit = limit() + FIELD_SIZE_PADDING;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PADDING;
      limit(newLimit);
      return this;
    }

    public Builder minimum(int value) {
      assert lastFieldSet == INDEX_MINIMUM - 1;
      int newLimit = limit() + FIELD_SIZE_MINIMUM;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_MINIMUM;
      limit(newLimit);
      return this;
    }

    public Builder capabilities(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"capabilities\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"capabilities\"", value));
      }
      if (lastFieldSet < INDEX_MINIMUM) {
        minimum(DEFAULT_MINIMUM);
      }
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      int newLimit = limit() + FIELD_SIZE_CAPABILITIES;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_CAPABILITIES;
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
    public Builder set(WindowFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public WindowFW build() {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(DEFAULT_CAPABILITIES);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
