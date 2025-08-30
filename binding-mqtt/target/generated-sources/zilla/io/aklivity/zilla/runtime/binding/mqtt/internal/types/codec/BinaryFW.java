// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class BinaryFW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 2;

  public static final int FIELD_OFFSET_BYTES = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final OctetsFW bytesRO = new OctetsFW();

  public int length() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public OctetsFW bytes() {
    return bytesRO;
  }

  @Override
  public BinaryFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    bytesRO.wrap(buffer, offset + FIELD_OFFSET_BYTES, offset + FIELD_OFFSET_BYTES + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public BinaryFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_BYTES + (int) length();
    if (limit > maxLimit || null == bytesRO.tryWrap(buffer, offset + FIELD_OFFSET_BYTES, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return bytesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("BINARY [length=%d, bytes=%s]", length(), bytes());
  }

  public static final class Builder extends Flyweight.Builder<BinaryFW> {
    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_BYTES = 0;

    private static final int FIELD_COUNT = 1;

    private int dynamicOffsetLength;

    private final OctetsFW.Builder bytesRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new BinaryFW());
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

    private OctetsFW.Builder bytes() {
      length(DEFAULT_LENGTH);
      assert lastFieldSet == INDEX_BYTES - 1;
      return bytesRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder bytes(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder bytesRW = bytes();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"bytes\" that does not default to null");
      }
      bytesRW.set(value);
      newLimit = bytesRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_BYTES;
      return this;
    }

    public Builder bytes(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder bytesRW = bytes();
      mutator.accept(bytesRW);
      int newLimit = bytesRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_BYTES;
      return this;
    }

    public Builder bytes(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder bytesRW = bytes();
      bytesRW.set(buffer, offset, length);
      int newLimit = bytesRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_BYTES;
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
    public Builder set(BinaryFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public BinaryFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
