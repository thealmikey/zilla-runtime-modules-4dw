// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.config;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConfigResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_VALUE = 0;

  public static final int FIELD_OFFSET_IS_READ_ONLY = 0;

  private static final int FIELD_SIZE_IS_READ_ONLY = 1;

  public static final int FIELD_OFFSET_IS_DEFAULT = FIELD_OFFSET_IS_READ_ONLY + FIELD_SIZE_IS_READ_ONLY;

  private static final int FIELD_SIZE_IS_DEFAULT = 1;

  public static final int FIELD_OFFSET_IS_SENSITIVE = FIELD_OFFSET_IS_DEFAULT + FIELD_SIZE_IS_DEFAULT;

  private static final int FIELD_SIZE_IS_SENSITIVE = 1;

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW valueRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW name() {
    return nameRO;
  }

  public String16FW value() {
    return valueRO;
  }

  public byte isReadOnly() {
    return buffer().getByte(valueRO.limit() + FIELD_OFFSET_IS_READ_ONLY);
  }

  public byte isDefault() {
    return buffer().getByte(valueRO.limit() + FIELD_OFFSET_IS_DEFAULT);
  }

  public byte isSensitive() {
    return buffer().getByte(valueRO.limit() + FIELD_OFFSET_IS_SENSITIVE);
  }

  @Override
  public ConfigResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameRO.wrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit);
    valueRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConfigResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (null == valueRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueRO.limit() + FIELD_OFFSET_IS_SENSITIVE + FIELD_SIZE_IS_SENSITIVE;
  }

  @Override
  public String toString() {
    return String.format("CONFIG_RESPONSE [name=%s, value=%s, isReadOnly=%d, isDefault=%d, isSensitive=%d]", nameRO.asString(), valueRO.asString(), isReadOnly(), isDefault(), isSensitive());
  }

  public static final class Builder extends Flyweight.Builder<ConfigResponseFW> {
    private static final int INDEX_NAME = 0;

    private static final int INDEX_VALUE = 1;

    private static final int INDEX_IS_READ_ONLY = 2;

    private static final int INDEX_IS_DEFAULT = 3;

    private static final int INDEX_IS_SENSITIVE = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder valueRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConfigResponseFW());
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

    private String16FW.Builder value() {
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(String value) {
      String16FW.Builder valueRW = value();
      valueRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
      return this;
    }

    public Builder value(String16FW value) {
      String16FW.Builder valueRW = value();
      valueRW.set(value);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      lastFieldSet = INDEX_VALUE;
      limit(valueRW.build().limit());
      return this;
    }

    public Builder isReadOnly(byte value) {
      assert lastFieldSet == INDEX_IS_READ_ONLY - 1;
      int newLimit = limit() + FIELD_SIZE_IS_READ_ONLY;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_IS_READ_ONLY;
      limit(newLimit);
      return this;
    }

    public Builder isDefault(byte value) {
      assert lastFieldSet == INDEX_IS_DEFAULT - 1;
      int newLimit = limit() + FIELD_SIZE_IS_DEFAULT;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_IS_DEFAULT;
      limit(newLimit);
      return this;
    }

    public Builder isSensitive(byte value) {
      assert lastFieldSet == INDEX_IS_SENSITIVE - 1;
      int newLimit = limit() + FIELD_SIZE_IS_SENSITIVE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_IS_SENSITIVE;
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
    public Builder set(ConfigResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConfigResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
