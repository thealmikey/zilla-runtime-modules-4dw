// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_ID = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  public static final int FIELD_OFFSET_TYPE = 0;

  private final String8FW idRO = new String8FW();

  private String8FW typeRO = new String8FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
  }

  public String8FW id() {
    return idRO;
  }

  public String8FW type() {
    return typeRO;
  }

  @Override
  public SseDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    idRO.wrap(buffer, offset + FIELD_OFFSET_ID, maxLimit);
    typeRO.wrap(buffer, idRO.limit() + FIELD_OFFSET_TYPE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SseDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == idRO.tryWrap(buffer, offset + FIELD_OFFSET_ID, maxLimit)) {
      return null;
    }
    if (null == typeRO.tryWrap(buffer, idRO.limit() + FIELD_OFFSET_TYPE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return typeRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SSE_DATA_EX [compositeId=%d, typeId=%d, timestamp=%d, id=%s, type=%s]", compositeId(), typeId(), timestamp(), idRO.asString(), typeRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<SseDataExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_TIMESTAMP = 2;

    public static final long DEFAULT_TIMESTAMP = 0;

    private static final int INDEX_ID = 3;

    private static final int INDEX_TYPE = 4;

    public static final String DEFAULT_TYPE = null;

    private static final int FIELD_COUNT = 5;

    private final String8FW.Builder idRW = new String8FW.Builder();

    private final String8FW.Builder typeRW = new String8FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SseDataExFW());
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

    public Builder timestamp(long value) {
      assert lastFieldSet == INDEX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    private String8FW.Builder id() {
      if (lastFieldSet < INDEX_TIMESTAMP) {
        timestamp(DEFAULT_TIMESTAMP);
      }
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

    private String8FW.Builder type() {
      assert lastFieldSet == INDEX_TYPE - 1;
      return typeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder type(String value) {
      String8FW.Builder typeRW = type();
      typeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
      return this;
    }

    public Builder type(String8FW value) {
      String8FW.Builder typeRW = type();
      typeRW.set(value);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
      return this;
    }

    public Builder type(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder typeRW = type();
      typeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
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
    public Builder set(SseDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SseDataExFW build() {
      if (lastFieldSet < INDEX_TYPE) {
        type((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
