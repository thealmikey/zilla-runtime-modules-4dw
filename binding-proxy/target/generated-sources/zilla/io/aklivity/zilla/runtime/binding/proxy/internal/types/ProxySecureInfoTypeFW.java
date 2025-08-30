// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxySecureInfoTypeFW extends Flyweight {
  private static final int FIELD_OFFSET_VALUE = 0;

  private static final int FIELD_SIZE_VALUE = BitUtil.SIZE_OF_BYTE;

  @Override
  public int limit() {
    return offset() + FIELD_SIZE_VALUE;
  }

  public ProxySecureInfoType get() {
    return ProxySecureInfoType.valueOf(buffer().getByte(offset() + FIELD_OFFSET_VALUE) & 0xFF);
  }

  @Override
  public ProxySecureInfoTypeFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null || limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public ProxySecureInfoTypeFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public String toString() {
    return maxLimit() == offset() ? "null" : get().toString();
  }

  public static final class Builder extends Flyweight.Builder<ProxySecureInfoTypeFW> {
    private boolean valueSet;

    public Builder() {
      super(new ProxySecureInfoTypeFW());
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }

    public Builder set(ProxySecureInfoTypeFW value) {
      int newLimit = offset() + value.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(offset(), value.buffer(), value.offset(), value.sizeof());
      limit(newLimit);
      valueSet = true;
      return this;
    }

    public Builder set(ProxySecureInfoType value) {
      MutableDirectBuffer buffer = buffer();
      int offset = offset();
      int newLimit = offset + FIELD_SIZE_VALUE;
      checkLimit(newLimit, maxLimit());
      buffer.putByte(offset, (byte) (value.value() & 0xFF));
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public ProxySecureInfoTypeFW build() {
      if (!valueSet) {
        throw new IllegalStateException("ProxySecureInfoType not set");
      }
      return super.build();
    }
  }
}
