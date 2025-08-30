// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.codec;

import io.aklivity.zilla.runtime.binding.tls.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsUnwrappedInfoFW extends Flyweight {
  public static final int FIELD_OFFSET_POSITION = 0;

  private static final int FIELD_SIZE_POSITION = 2;

  public int position() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_POSITION, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  @Override
  public TlsUnwrappedInfoFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TlsUnwrappedInfoFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_POSITION + FIELD_SIZE_POSITION;
  }

  @Override
  public String toString() {
    return String.format("TLS_UNWRAPPED_INFO [position=%d]", position());
  }

  public static final class Builder extends Flyweight.Builder<TlsUnwrappedInfoFW> {
    private static final int INDEX_POSITION = 0;

    public static final int DEFAULT_POSITION = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new TlsUnwrappedInfoFW());
    }

    public Builder position(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"position\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"position\"", value));
      }
      assert lastFieldSet == INDEX_POSITION - 1;
      int newLimit = limit() + FIELD_SIZE_POSITION;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_POSITION;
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
    public Builder set(TlsUnwrappedInfoFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TlsUnwrappedInfoFW build() {
      if (lastFieldSet < INDEX_POSITION) {
        position(DEFAULT_POSITION);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
