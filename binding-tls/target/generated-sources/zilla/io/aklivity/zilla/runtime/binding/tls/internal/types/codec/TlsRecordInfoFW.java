// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.codec;

import io.aklivity.zilla.runtime.binding.tls.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsRecordInfoFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  private static final int FIELD_SIZE_TYPE = 1;

  public static final int FIELD_OFFSET_VERSION = FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 2;

  private final TlsProtocolVersionFW versionRO = new TlsProtocolVersionFW();

  public int type() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE) & 0xFF);
  }

  public TlsProtocolVersionFW version() {
    return versionRO;
  }

  public int length() {
    return (int)(buffer().getShort(versionRO.limit() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  @Override
  public TlsRecordInfoFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    versionRO.wrap(buffer, offset + FIELD_OFFSET_VERSION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TlsRecordInfoFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == versionRO.tryWrap(buffer, offset + FIELD_OFFSET_VERSION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return versionRO.limit() + FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;
  }

  @Override
  public String toString() {
    return String.format("TLS_RECORD_INFO [type=%d, version=%s, length=%d]", type(), version(), length());
  }

  public static final class Builder extends Flyweight.Builder<TlsRecordInfoFW> {
    private static final int INDEX_TYPE = 0;

    private static final int INDEX_VERSION = 1;

    private static final int INDEX_LENGTH = 2;

    private static final int FIELD_COUNT = 3;

    private final TlsProtocolVersionFW.Builder versionRW = new TlsProtocolVersionFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new TlsRecordInfoFW());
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

    public Builder version(Consumer<TlsProtocolVersionFW.Builder> mutator) {
      assert lastFieldSet == INDEX_VERSION - 1;
      TlsProtocolVersionFW.Builder versionRW = this.versionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(versionRW);
      limit(versionRW.build().limit());
      lastFieldSet = INDEX_VERSION;
      return this;
    }

    public Builder version(TlsProtocolVersionFW field) {
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VERSION;
      return this;
    }

    public Builder length(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"length\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"length\"", value));
      }
      if (lastFieldSet < INDEX_VERSION) {
        version(b -> { });
      }
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LENGTH;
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
    public Builder set(TlsRecordInfoFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TlsRecordInfoFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
