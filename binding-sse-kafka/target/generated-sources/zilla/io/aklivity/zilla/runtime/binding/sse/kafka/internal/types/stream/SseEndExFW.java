// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseEndExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_ID = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final String8FW idRO = new String8FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String8FW id() {
    return idRO;
  }

  @Override
  public SseEndExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    idRO.wrap(buffer, offset + FIELD_OFFSET_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SseEndExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == idRO.tryWrap(buffer, offset + FIELD_OFFSET_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return idRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SSE_END_EX [compositeId=%d, typeId=%d, id=%s]", compositeId(), typeId(), idRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<SseEndExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_ID = 2;

    private static final int FIELD_COUNT = 3;

    private final String8FW.Builder idRW = new String8FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SseEndExFW());
    }

    public Builder compositeId(long value) {
      assert lastFieldSet == INDEX_COMPOSITE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_COMPOSITE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_COMPOSITE_ID;
      limit(newLimit);
      return this;
    }

    public Builder typeId(int value) {
      if (lastFieldSet < INDEX_COMPOSITE_ID) {
        compositeId(DEFAULT_COMPOSITE_ID);
      }
      assert lastFieldSet == INDEX_TYPE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TYPE_ID;
      limit(newLimit);
      return this;
    }

    private String8FW.Builder id() {
      assert lastFieldSet == INDEX_ID - 1;
      return idRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder id(String value) {
      String8FW.Builder idRW = id();
      idRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
      return this;
    }

    public Builder id(String8FW value) {
      String8FW.Builder idRW = id();
      idRW.set(value);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
      return this;
    }

    public Builder id(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder idRW = id();
      idRW.set(buffer, offset, length);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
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
    public Builder set(SseEndExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SseEndExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
