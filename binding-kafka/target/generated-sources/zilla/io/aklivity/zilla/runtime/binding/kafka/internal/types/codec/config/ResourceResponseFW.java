// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.config;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ResourceResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_ERROR_CODE = 0;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_ERROR_MESSAGE = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  public static final int FIELD_OFFSET_TYPE = 0;

  private static final int FIELD_SIZE_TYPE = 1;

  public static final int FIELD_OFFSET_NAME = FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;

  public static final int FIELD_OFFSET_CONFIG_COUNT = 0;

  private static final int FIELD_SIZE_CONFIG_COUNT = 4;

  private final String16FW errorMessageRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public String16FW errorMessage() {
    return errorMessageRO;
  }

  public byte type() {
    return buffer().getByte(errorMessageRO.limit() + FIELD_OFFSET_TYPE);
  }

  public String16FW name() {
    return nameRO;
  }

  public int configCount() {
    return buffer().getInt(nameRO.limit() + FIELD_OFFSET_CONFIG_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ResourceResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    errorMessageRO.wrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit);
    nameRO.wrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_NAME, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ResourceResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == errorMessageRO.tryWrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return nameRO.limit() + FIELD_OFFSET_CONFIG_COUNT + FIELD_SIZE_CONFIG_COUNT;
  }

  @Override
  public String toString() {
    return String.format("RESOURCE_RESPONSE [errorCode=%d, errorMessage=%s, type=%d, name=%s, configCount=%d]", errorCode(), errorMessageRO.asString(), type(), nameRO.asString(), configCount());
  }

  public static final class Builder extends Flyweight.Builder<ResourceResponseFW> {
    private static final int INDEX_ERROR_CODE = 0;

    private static final int INDEX_ERROR_MESSAGE = 1;

    private static final int INDEX_TYPE = 2;

    private static final int INDEX_NAME = 3;

    private static final int INDEX_CONFIG_COUNT = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder errorMessageRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new ResourceResponseFW());
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder errorMessage() {
      assert lastFieldSet == INDEX_ERROR_MESSAGE - 1;
      return errorMessageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder errorMessage(String value) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    public Builder errorMessage(String16FW value) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(value);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    public Builder errorMessage(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    public Builder type(byte value) {
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_TYPE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder name() {
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(String value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(String16FW value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder configCount(int value) {
      assert lastFieldSet == INDEX_CONFIG_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_CONFIG_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CONFIG_COUNT;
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
    public Builder set(ResourceResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ResourceResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
