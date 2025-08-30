// TODO: license
package io.aklivity.zilla.runtime.model.protobuf.internal.types.event;

import io.aklivity.zilla.runtime.model.protobuf.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.model.protobuf.internal.types.Flyweight;
import io.aklivity.zilla.runtime.model.protobuf.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProtobufModelValidationFailedExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_ERROR = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final String16FW errorRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW error() {
    return errorRO;
  }

  @Override
  public ProtobufModelValidationFailedExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    errorRO.wrap(buffer, offset + FIELD_OFFSET_ERROR, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProtobufModelValidationFailedExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == errorRO.tryWrap(buffer, offset + FIELD_OFFSET_ERROR, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return errorRO.limit();
  }

  @Override
  public String toString() {
    return String.format("PROTOBUF_MODEL_VALIDATION_FAILED_EX [compositeId=%d, typeId=%d, error=%s]", compositeId(), typeId(), errorRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<ProtobufModelValidationFailedExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_ERROR = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder errorRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProtobufModelValidationFailedExFW());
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

    private String16FW.Builder error() {
      assert lastFieldSet == INDEX_ERROR - 1;
      return errorRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder error(String value) {
      String16FW.Builder errorRW = error();
      errorRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_ERROR;
      limit(errorRW.build().limit());
      return this;
    }

    public Builder error(String16FW value) {
      String16FW.Builder errorRW = error();
      errorRW.set(value);
      lastFieldSet = INDEX_ERROR;
      limit(errorRW.build().limit());
      return this;
    }

    public Builder error(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder errorRW = error();
      errorRW.set(buffer, offset, length);
      lastFieldSet = INDEX_ERROR;
      limit(errorRW.build().limit());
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
    public Builder set(ProtobufModelValidationFailedExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProtobufModelValidationFailedExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
