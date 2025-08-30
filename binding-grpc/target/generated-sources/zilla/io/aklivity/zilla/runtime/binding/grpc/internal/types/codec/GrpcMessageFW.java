// TODO: license
package io.aklivity.zilla.runtime.binding.grpc.internal.types.codec;

import io.aklivity.zilla.runtime.binding.grpc.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.grpc.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcMessageFW extends Flyweight {
  public static final int FIELD_OFFSET_FLAG = 0;

  private static final int FIELD_SIZE_FLAG = 1;

  public static final int FIELD_OFFSET_LENGTH = FIELD_OFFSET_FLAG + FIELD_SIZE_FLAG;

  private static final int FIELD_SIZE_LENGTH = 4;

  public int flag() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_FLAG) & 0xFF);
  }

  public int length() {
    return buffer().getInt(offset() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public GrpcMessageFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public GrpcMessageFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;
  }

  @Override
  public String toString() {
    return String.format("GRPC_MESSAGE [flag=%d, length=%d]", flag(), length());
  }

  public static final class Builder extends Flyweight.Builder<GrpcMessageFW> {
    private static final int INDEX_FLAG = 0;

    private static final int INDEX_LENGTH = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new GrpcMessageFW());
    }

    public Builder flag(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flag\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flag\"", value));
      }
      assert lastFieldSet == INDEX_FLAG - 1;
      int newLimit = limit() + FIELD_SIZE_FLAG;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAG;
      limit(newLimit);
      return this;
    }

    public Builder length(int value) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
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
    public Builder set(GrpcMessageFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public GrpcMessageFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
