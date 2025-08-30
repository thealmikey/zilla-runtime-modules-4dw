// TODO: license
package io.aklivity.zilla.runtime.catalog.apicurio.internal.types;

import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ApicurioDefaultIdFW extends Flyweight {
  public static final int FIELD_OFFSET_MAGIC = 0;

  private static final int FIELD_SIZE_MAGIC = 1;

  public static final int FIELD_OFFSET_SCHEMA_ID = FIELD_OFFSET_MAGIC + FIELD_SIZE_MAGIC;

  private static final int FIELD_SIZE_SCHEMA_ID = 8;

  public int magic() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_MAGIC) & 0xFF);
  }

  public long schemaId() {
    return buffer().getLong(offset() + FIELD_OFFSET_SCHEMA_ID, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ApicurioDefaultIdFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ApicurioDefaultIdFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_SCHEMA_ID + FIELD_SIZE_SCHEMA_ID;
  }

  @Override
  public String toString() {
    return String.format("APICURIO_DEFAULT_ID [magic=%d, schemaId=%d]", magic(), schemaId());
  }

  public static final class Builder extends Flyweight.Builder<ApicurioDefaultIdFW> {
    private static final int INDEX_MAGIC = 0;

    public static final int DEFAULT_MAGIC = 0;

    private static final int INDEX_SCHEMA_ID = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ApicurioDefaultIdFW());
    }

    public Builder magic(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"magic\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"magic\"", value));
      }
      assert lastFieldSet == INDEX_MAGIC - 1;
      int newLimit = limit() + FIELD_SIZE_MAGIC;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_MAGIC;
      limit(newLimit);
      return this;
    }

    public Builder schemaId(long value) {
      if (lastFieldSet < INDEX_MAGIC) {
        magic(DEFAULT_MAGIC);
      }
      assert lastFieldSet == INDEX_SCHEMA_ID - 1;
      int newLimit = limit() + FIELD_SIZE_SCHEMA_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_SCHEMA_ID;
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
    public Builder set(ApicurioDefaultIdFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ApicurioDefaultIdFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
