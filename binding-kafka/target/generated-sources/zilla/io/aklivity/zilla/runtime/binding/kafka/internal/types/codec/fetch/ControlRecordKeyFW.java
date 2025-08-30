// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ControlRecordKeyFW extends Flyweight {
  public static final int FIELD_OFFSET_VERSION = 0;

  private static final int FIELD_SIZE_VERSION = 2;

  public static final int FIELD_OFFSET_TYPE = FIELD_OFFSET_VERSION + FIELD_SIZE_VERSION;

  private static final int FIELD_SIZE_TYPE = 2;

  public short version() {
    return buffer().getShort(offset() + FIELD_OFFSET_VERSION, ByteOrder.BIG_ENDIAN);
  }

  public short type() {
    return buffer().getShort(offset() + FIELD_OFFSET_TYPE, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ControlRecordKeyFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ControlRecordKeyFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;
  }

  @Override
  public String toString() {
    return String.format("CONTROL_RECORD_KEY [version=%d, type=%d]", version(), type());
  }

  public static final class Builder extends Flyweight.Builder<ControlRecordKeyFW> {
    private static final int INDEX_VERSION = 0;

    private static final int INDEX_TYPE = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ControlRecordKeyFW());
    }

    public Builder version(short value) {
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_VERSION;
      limit(newLimit);
      return this;
    }

    public Builder type(short value) {
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TYPE;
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
    public Builder set(ControlRecordKeyFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ControlRecordKeyFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
