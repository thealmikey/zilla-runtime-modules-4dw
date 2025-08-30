// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.alter_configs;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ResourceResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_ERROR = 0;

  private static final int FIELD_SIZE_ERROR = 2;

  public static final int FIELD_OFFSET_MESSAGE = FIELD_OFFSET_ERROR + FIELD_SIZE_ERROR;

  public static final int FIELD_OFFSET_TYPE = 0;

  private static final int FIELD_SIZE_TYPE = 1;

  public static final int FIELD_OFFSET_NAME = FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;

  private String16FW messageRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public short error() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR, ByteOrder.BIG_ENDIAN);
  }

  public String16FW message() {
    return messageRO;
  }

  public int type() {
    return (int)(buffer().getByte(messageRO.limit() + FIELD_OFFSET_TYPE) & 0xFF);
  }

  public String16FW name() {
    return nameRO;
  }

  @Override
  public ResourceResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    messageRO.wrap(buffer, offset + FIELD_OFFSET_MESSAGE, maxLimit);
    nameRO.wrap(buffer, messageRO.limit() + FIELD_OFFSET_NAME, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ResourceResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == messageRO.tryWrap(buffer, offset + FIELD_OFFSET_MESSAGE, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, messageRO.limit() + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return nameRO.limit();
  }

  @Override
  public String toString() {
    return String.format("RESOURCE_RESPONSE [error=%d, message=%s, type=%d, name=%s]", error(), messageRO.asString(), type(), nameRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<ResourceResponseFW> {
    private static final int INDEX_ERROR = 0;

    private static final int INDEX_MESSAGE = 1;

    public static final String DEFAULT_MESSAGE = null;

    private static final int INDEX_TYPE = 2;

    private static final int INDEX_NAME = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder messageRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new ResourceResponseFW());
    }

    public Builder error(short value) {
      assert lastFieldSet == INDEX_ERROR - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder message() {
      assert lastFieldSet == INDEX_MESSAGE - 1;
      return messageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder message(String value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(String16FW value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder messageRW = message();
      messageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder type(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"type\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"type\"", value));
      }
      if (lastFieldSet < INDEX_MESSAGE) {
        message((String) null);
      }
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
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
