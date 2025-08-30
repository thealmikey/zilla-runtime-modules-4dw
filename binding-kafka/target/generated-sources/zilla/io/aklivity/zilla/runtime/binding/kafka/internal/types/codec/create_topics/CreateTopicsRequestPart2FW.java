// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.create_topics;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class CreateTopicsRequestPart2FW extends Flyweight {
  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_VALIDATE_ONLY = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  private static final int FIELD_SIZE_VALIDATE_ONLY = 1;

  public int timeout() {
    return buffer().getInt(offset() + FIELD_OFFSET_TIMEOUT, ByteOrder.BIG_ENDIAN);
  }

  public int validate_only() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_VALIDATE_ONLY) & 0xFF);
  }

  @Override
  public CreateTopicsRequestPart2FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public CreateTopicsRequestPart2FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_VALIDATE_ONLY + FIELD_SIZE_VALIDATE_ONLY;
  }

  @Override
  public String toString() {
    return String.format("CREATE_TOPICS_REQUEST_PART2 [timeout=%d, validate_only=%d]", timeout(), validate_only());
  }

  public static final class Builder extends Flyweight.Builder<CreateTopicsRequestPart2FW> {
    private static final int INDEX_TIMEOUT = 0;

    private static final int INDEX_VALIDATE_ONLY = 1;

    private static final int FIELD_COUNT = 2;

    private int lastFieldSet = -1;

    public Builder() {
      super(new CreateTopicsRequestPart2FW());
    }

    public Builder timeout(int value) {
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TIMEOUT;
      limit(newLimit);
      return this;
    }

    public Builder validate_only(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"validate_only\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"validate_only\"", value));
      }
      assert lastFieldSet == INDEX_VALIDATE_ONLY - 1;
      int newLimit = limit() + FIELD_SIZE_VALIDATE_ONLY;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_VALIDATE_ONLY;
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
    public Builder set(CreateTopicsRequestPart2FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public CreateTopicsRequestPart2FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
