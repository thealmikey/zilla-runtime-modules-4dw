// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types.codec;

import io.aklivity.zilla.runtime.binding.proxy.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.proxy.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyTlvSslFW extends Flyweight {
  public static final int FIELD_OFFSET_CLIENT = 0;

  private static final int FIELD_SIZE_CLIENT = 1;

  public static final int FIELD_OFFSET_VERIFY = FIELD_OFFSET_CLIENT + FIELD_SIZE_CLIENT;

  private static final int FIELD_SIZE_VERIFY = 4;

  public int client() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_CLIENT) & 0xFF);
  }

  public long verify() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_VERIFY, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  @Override
  public ProxyTlvSslFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProxyTlvSslFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_VERIFY + FIELD_SIZE_VERIFY;
  }

  @Override
  public String toString() {
    return String.format("PROXY_TLV_SSL [client=%d, verify=%d]", client(), verify());
  }

  public static final class Builder extends Flyweight.Builder<ProxyTlvSslFW> {
    private static final int INDEX_CLIENT = 0;

    private static final int INDEX_VERIFY = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProxyTlvSslFW());
    }

    public Builder client(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"client\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"client\"", value));
      }
      assert lastFieldSet == INDEX_CLIENT - 1;
      int newLimit = limit() + FIELD_SIZE_CLIENT;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_CLIENT;
      limit(newLimit);
      return this;
    }

    public Builder verify(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"verify\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"verify\"", value));
      }
      assert lastFieldSet == INDEX_VERIFY - 1;
      int newLimit = limit() + FIELD_SIZE_VERIFY;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_VERIFY;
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
    public Builder set(ProxyTlvSslFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProxyTlvSslFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
