// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types.codec;

import io.aklivity.zilla.runtime.binding.proxy.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.proxy.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.proxy.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyTlvValueFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  private static final int FIELD_SIZE_TYPE = 1;

  public static final int FIELD_OFFSET_LENGTH = FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;

  private static final int FIELD_SIZE_LENGTH = 2;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final OctetsFW valueRO = new OctetsFW();

  public int type() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE) & 0xFF);
  }

  public int length() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public OctetsFW value() {
    return valueRO;
  }

  @Override
  public ProxyTlvValueFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    valueRO.wrap(buffer, offset + FIELD_OFFSET_VALUE, offset + FIELD_OFFSET_VALUE + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProxyTlvValueFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_VALUE + (int) length();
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
    return String.format("PROXY_TLV_VALUE [type=%d, length=%d, value=%s]", type(), length(), value());
  }

  public static final class Builder extends Flyweight.Builder<ProxyTlvValueFW> {
    private static final int INDEX_TYPE = 0;

    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_VALUE = 1;

    private static final int FIELD_COUNT = 2;

    private int dynamicOffsetLength;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProxyTlvValueFW());
    }

    public Builder type(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"type\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"type\"", value));
      }
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_TYPE;
      limit(newLimit);
      return this;
    }

    private Builder length(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"length\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"length\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      length(DEFAULT_LENGTH);
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder valueRW = value();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"value\" that does not default to null");
      }
      valueRW.set(value);
      newLimit = valueRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(ProxyTlvValueFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProxyTlvValueFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
