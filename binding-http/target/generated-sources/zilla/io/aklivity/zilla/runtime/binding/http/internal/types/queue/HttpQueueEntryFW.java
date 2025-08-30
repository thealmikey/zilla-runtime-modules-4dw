// TODO: license
package io.aklivity.zilla.runtime.binding.http.internal.types.queue;

import io.aklivity.zilla.runtime.binding.http.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.http.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.http.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class HttpQueueEntryFW extends Flyweight {
  public static final int FIELD_OFFSET_STREAM_ID = 0;

  private static final int FIELD_SIZE_STREAM_ID = 4;

  public static final int FIELD_OFFSET_TRACE_ID = FIELD_OFFSET_STREAM_ID + FIELD_SIZE_STREAM_ID;

  private static final int FIELD_SIZE_TRACE_ID = 8;

  public static final int FIELD_OFFSET_AUTHORIZATION = FIELD_OFFSET_TRACE_ID + FIELD_SIZE_TRACE_ID;

  private static final int FIELD_SIZE_AUTHORIZATION = 8;

  public static final int FIELD_OFFSET_VALUE_LENGTH = FIELD_OFFSET_AUTHORIZATION + FIELD_SIZE_AUTHORIZATION;

  private static final int FIELD_SIZE_VALUE_LENGTH = 4;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_VALUE_LENGTH + FIELD_SIZE_VALUE_LENGTH;

  private OctetsFW valueRO = new OctetsFW();

  public int streamId() {
    return buffer().getInt(offset() + FIELD_OFFSET_STREAM_ID);
  }

  public long traceId() {
    return buffer().getLong(offset() + FIELD_OFFSET_TRACE_ID);
  }

  public long authorization() {
    return buffer().getLong(offset() + FIELD_OFFSET_AUTHORIZATION);
  }

  public int valueLength() {
    return buffer().getInt(offset() + FIELD_OFFSET_VALUE_LENGTH);
  }

  public OctetsFW value() {
    return valueLength() == -1 ? null : valueRO;
  }

  @Override
  public HttpQueueEntryFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    valueRO.wrap(buffer, offset + FIELD_OFFSET_VALUE, offset + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public HttpQueueEntryFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength());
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
    return String.format("HTTP_QUEUE_ENTRY [streamId=%d, traceId=%d, authorization=%d, valueLength=%d, value=%s]", streamId(), traceId(), authorization(), valueLength(), value());
  }

  public static final class Builder extends Flyweight.Builder<HttpQueueEntryFW> {
    private static final int INDEX_STREAM_ID = 0;

    private static final int INDEX_TRACE_ID = 1;

    private static final int INDEX_AUTHORIZATION = 2;

    public static final int DEFAULT_VALUE_LENGTH = 0;

    private static final int INDEX_VALUE = 3;

    private static final int FIELD_COUNT = 4;

    private int dynamicOffsetValueLength;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new HttpQueueEntryFW());
    }

    public Builder streamId(int value) {
      assert lastFieldSet == INDEX_STREAM_ID - 1;
      int newLimit = limit() + FIELD_SIZE_STREAM_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_STREAM_ID;
      limit(newLimit);
      return this;
    }

    public Builder traceId(long value) {
      assert lastFieldSet == INDEX_TRACE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TRACE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TRACE_ID;
      limit(newLimit);
      return this;
    }

    public Builder authorization(long value) {
      assert lastFieldSet == INDEX_AUTHORIZATION - 1;
      int newLimit = limit() + FIELD_SIZE_AUTHORIZATION;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_AUTHORIZATION;
      limit(newLimit);
      return this;
    }

    private Builder valueLength(int value) {
      int newLimit = limit() + FIELD_SIZE_VALUE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetValueLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      valueLength(DEFAULT_VALUE_LENGTH);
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
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetValueLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetValueLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(HttpQueueEntryFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public HttpQueueEntryFW build() {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetValueLength);
        valueLength(-1);
        limit(limit);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
