// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.codec;

import io.aklivity.zilla.runtime.binding.tls.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsProtocolVersionFW extends Flyweight {
  public static final int FIELD_OFFSET_MAJOR = 0;

  private static final int FIELD_SIZE_MAJOR = 1;

  public static final int FIELD_OFFSET_MINOR = FIELD_OFFSET_MAJOR + FIELD_SIZE_MAJOR;

  private static final int FIELD_SIZE_MINOR = 1;

  public int major() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_MAJOR) & 0xFF);
  }

  public int minor() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_MINOR) & 0xFF);
  }

  @Override
  public TlsProtocolVersionFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TlsProtocolVersionFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_MINOR + FIELD_SIZE_MINOR;
  }

  @Override
  public String toString() {
    return String.format("TLS_PROTOCOL_VERSION [major=%d, minor=%d]", major(), minor());
  }

  public static final class Builder extends Flyweight.Builder<TlsProtocolVersionFW> {
    private static final int INDEX_MAJOR = 0;

    private static final int INDEX_MINOR = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new TlsProtocolVersionFW());
    }

    public Builder major(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"major\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"major\"", value));
      }
      assert lastFieldSet == INDEX_MAJOR - 1;
      int newLimit = limit() + FIELD_SIZE_MAJOR;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_MAJOR;
      limit(newLimit);
      return this;
    }

    public Builder minor(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"minor\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"minor\"", value));
      }
      assert lastFieldSet == INDEX_MINOR - 1;
      int newLimit = limit() + FIELD_SIZE_MINOR;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_MINOR;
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
    public Builder set(TlsProtocolVersionFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TlsProtocolVersionFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
