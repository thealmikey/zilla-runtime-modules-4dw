// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

public final class VarStringFW extends StringFW {
  private static final int FIELD_MAX_SIZE_LENGTH = BitUtil.SIZE_OF_INT + 1;

  private final Varuint32nFW lengthRO = new Varuint32nFW();

  private final DirectBuffer valueRO = new UnsafeBuffer(0L, 0);

  public VarStringFW() {
  }

  public VarStringFW(String value) {
    this(value, StandardCharsets.UTF_8);
  }

  public VarStringFW(String value, Charset charset) {
    final byte[] encoded = value != null ? value.getBytes(charset) : null;
    final int encodedSize = encoded != null ? encoded.length : 1;
    final MutableDirectBuffer buffer = new UnsafeBuffer(new byte[FIELD_MAX_SIZE_LENGTH + encodedSize]);
    new Builder().wrap(buffer, 0, buffer.capacity()).set(value, charset).build();;
  }

  @Override
  public int fieldSizeLength() {
    return lengthRO.sizeof();
  }

  @Override
  public int limit() {
    return lengthRO.limit() + Math.max(length(), 0);
  }

  public DirectBuffer value() {
    return length() == -1 ? null : valueRO;
  }

  @Override
  public String asString() {
    if (maxLimit() == offset() || length() == -1) {
      return null;
    }
    return buffer().getStringWithoutLengthUtf8(lengthRO.limit(), length());
  }

  @Override
  public VarStringFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit) || null == lengthRO.tryWrap(buffer, offset, maxLimit) || limit() > maxLimit) {
      return null;
    }
    int length = length();
    if (length != -1) {
      valueRO.wrap(buffer, lengthRO.limit(), length);
    }
    return this;
  }

  @Override
  public VarStringFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    lengthRO.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    int length = length();
    if (length != -1) {
      valueRO.wrap(buffer, lengthRO.limit(), length);
    }
    return this;
  }

  @Override
  public String toString() {
    return maxLimit() == offset() ? "null" : String.format("\"%s\"", asString());
  }

  public int length() {
    int length = lengthRO.value();
    return length < 0 ? -1 : length;
  }

  public static final class Builder extends StringFW.Builder<VarStringFW> {
    private Varuint32nFW.Builder lengthRW = new Varuint32nFW.Builder();

    private boolean valueSet;

    public Builder() {
      super(new VarStringFW());
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      checkLimit(offset + 1, maxLimit);
      super.wrap(buffer, offset, maxLimit);
      lengthRW.wrap(buffer, offset, maxLimit);
      this.valueSet = false;
      return this;
    }

    @Override
    public Builder set(StringFW value) {
      int len = value.length();
      if (len == -1) {
        limit(lengthRW.set(-1).build().limit());
      } else {
        Varuint32nFW length = lengthRW.set(len).build();
        int newLimit = length.limit() + length.value();
        checkLimit(newLimit, maxLimit());
        buffer().putBytes(length.limit(), value.buffer(), value.offset() + value.fieldSizeLength(), len);
        limit(newLimit);
      }
      valueSet = true;
      return this;
    }

    @Override
    public Builder set(DirectBuffer srcBuffer, int srcOffset, int srcLength) {
      checkLength(srcLength);
      Varuint32nFW length = lengthRW.set(srcLength).build();
      int newLimit = length.limit() + length.value();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(length.limit(), srcBuffer, srcOffset, srcLength);
      limit(newLimit);
      valueSet = true;
      return this;
    }

    @Override
    public Builder set(String value, Charset charset) {
      if (value == null) {
        limit(lengthRW.set(-1).build().limit());
      } else {
        byte[] charBytes = value.getBytes(charset);
        checkLength(charBytes.length);
        Varuint32nFW length = lengthRW.set(charBytes.length).build();
        int newLimit = length.limit() + length.value();
        checkLimit(newLimit, maxLimit());
        buffer().putBytes(length.limit(), charBytes);
        limit(newLimit);
      }
      valueSet = true;
      return this;
    }

    private static void checkLength(int length) {
      final int maxLength = Integer.MAX_VALUE - 1;
      if (length > maxLength) {
        final String msg = String.format("length=%d is beyond maximum length=%d", length, maxLength);
        throw new IllegalArgumentException(msg);
      }
    }

    @Override
    public VarStringFW build() {
      if (!valueSet) {
        set(null, StandardCharsets.UTF_8);
      }
      return super.build();
    }
  }
}
