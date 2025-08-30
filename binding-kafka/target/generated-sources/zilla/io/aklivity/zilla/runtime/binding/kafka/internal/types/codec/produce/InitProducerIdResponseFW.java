// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class InitProducerIdResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID, ByteOrder.BIG_ENDIAN);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public InitProducerIdResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public InitProducerIdResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return offset() + FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;
  }

  @Override
  public String toString() {
    return String.format("INIT_PRODUCER_ID_RESPONSE [correlationId=%d, throttleTimeMillis=%d, errorCode=%d, producerId=%d, producerEpoch=%d]", correlationId(), throttleTimeMillis(), errorCode(), producerId(), producerEpoch());
  }

  public static final class Builder extends Flyweight.Builder<InitProducerIdResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_THROTTLE_TIME_MILLIS = 1;

    private static final int INDEX_ERROR_CODE = 2;

    private static final int INDEX_PRODUCER_ID = 3;

    private static final int INDEX_PRODUCER_EPOCH = 4;

    private static final int FIELD_COUNT = 5;

    private int lastFieldSet = -1;

    public Builder() {
      super(new InitProducerIdResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder throttleTimeMillis(int value) {
      assert lastFieldSet == INDEX_THROTTLE_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE_TIME_MILLIS;
      limit(newLimit);
      return this;
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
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

    public Builder producerEpoch(short value) {
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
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
    public Builder set(InitProducerIdResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public InitProducerIdResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
