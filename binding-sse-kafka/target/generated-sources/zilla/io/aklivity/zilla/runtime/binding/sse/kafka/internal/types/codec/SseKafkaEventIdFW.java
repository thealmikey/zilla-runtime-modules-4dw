// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.codec;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseKafkaEventIdFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_V1 = 1;

  public static final int FIELD_OFFSET_V1 = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private SseKafkaEventIdV1FW v1RO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public SseKafkaEventIdV1FW v1() {
    if (v1RO == null) {
      v1RO = new SseKafkaEventIdV1FW();
    }
    return v1RO;
  }

  @Override
  public SseKafkaEventIdFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_V1: {
        if (v1().tryWrap(buffer, offset + FIELD_OFFSET_V1, maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public SseKafkaEventIdFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_V1: {
        v1().wrap(buffer, offset + FIELD_OFFSET_V1, maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case KIND_V1: {
        return v1().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_V1: {
        return String.format("SSE_KAFKA_EVENT_ID [v1=%s]", v1());
      }
      default: {
        return String.format("SSE_KAFKA_EVENT_ID [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<SseKafkaEventIdFW> {
    private SseKafkaEventIdV1FW.Builder v1RW;

    public Builder() {
      super(new SseKafkaEventIdFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private SseKafkaEventIdV1FW.Builder v1() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (v1RW == null) {
        v1RW = new SseKafkaEventIdV1FW.Builder();
      }
      return v1RW.wrap(buffer(), offset() + FIELD_OFFSET_V1, newLimit);
    }

    public Builder v1(Consumer<SseKafkaEventIdV1FW.Builder> mutator) {
      kind(KIND_V1);
      SseKafkaEventIdV1FW.Builder v1 = v1();
      mutator.accept(v1);
      limit(v1.build().limit());
      return this;
    }

    public Builder v1(SseKafkaEventIdV1FW field) {
      kind(KIND_V1);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
