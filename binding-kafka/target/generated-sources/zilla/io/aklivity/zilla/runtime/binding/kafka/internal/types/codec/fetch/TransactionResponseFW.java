// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.fetch;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TransactionResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_PRODUCER_ID = 0;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_FIRST_OFFSET = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_FIRST_OFFSET = 8;

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID, ByteOrder.BIG_ENDIAN);
  }

  public long firstOffset() {
    return buffer().getLong(offset() + FIELD_OFFSET_FIRST_OFFSET, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public TransactionResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TransactionResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_FIRST_OFFSET + FIELD_SIZE_FIRST_OFFSET;
  }

  @Override
  public String toString() {
    return String.format("TRANSACTION_RESPONSE [producerId=%d, firstOffset=%d]", producerId(), firstOffset());
  }

  public static final class Builder extends Flyweight.Builder<TransactionResponseFW> {
    private static final int INDEX_PRODUCER_ID = 0;

    private static final int INDEX_FIRST_OFFSET = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new TransactionResponseFW());
    }

    public Builder producerId(long value) {
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder firstOffset(long value) {
      assert lastFieldSet == INDEX_FIRST_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_FIRST_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_FIRST_OFFSET;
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
    public Builder set(TransactionResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TransactionResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
