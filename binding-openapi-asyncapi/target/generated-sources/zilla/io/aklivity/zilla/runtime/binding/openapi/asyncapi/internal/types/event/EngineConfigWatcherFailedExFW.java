// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class EngineConfigWatcherFailedExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_REASON = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final String16FW reasonRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW reason() {
    return reasonRO;
  }

  @Override
  public EngineConfigWatcherFailedExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    reasonRO.wrap(buffer, offset + FIELD_OFFSET_REASON, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public EngineConfigWatcherFailedExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == reasonRO.tryWrap(buffer, offset + FIELD_OFFSET_REASON, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return reasonRO.limit();
  }

  @Override
  public String toString() {
    return String.format("ENGINE_CONFIG_WATCHER_FAILED_EX [compositeId=%d, typeId=%d, reason=%s]", compositeId(), typeId(), reasonRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<EngineConfigWatcherFailedExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_REASON = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder reasonRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new EngineConfigWatcherFailedExFW());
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

    private String16FW.Builder reason() {
      assert lastFieldSet == INDEX_REASON - 1;
      return reasonRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder reason(String value) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
      return this;
    }

    public Builder reason(String16FW value) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(value);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
      return this;
    }

    public Builder reason(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(buffer, offset, length);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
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
    public Builder set(EngineConfigWatcherFailedExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public EngineConfigWatcherFailedExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
