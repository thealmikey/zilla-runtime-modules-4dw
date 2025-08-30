// TODO: license
package io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types;

import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcKafkaMessageFieldFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_V1 = 1;

  public static final int FIELD_OFFSET_V1 = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private GrpcKafkaMessageFieldV1FW v1RO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public GrpcKafkaMessageFieldV1FW v1() {
    if (v1RO == null) {
      v1RO = new GrpcKafkaMessageFieldV1FW();
    }
    return v1RO;
  }

  @Override
  public GrpcKafkaMessageFieldFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
  public GrpcKafkaMessageFieldFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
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
        return String.format("GRPC_KAFKA_MESSAGE_FIELD [v1=%s]", v1());
      }
      default: {
        return String.format("GRPC_KAFKA_MESSAGE_FIELD [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<GrpcKafkaMessageFieldFW> {
    private GrpcKafkaMessageFieldV1FW.Builder v1RW;

    public Builder() {
      super(new GrpcKafkaMessageFieldFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private GrpcKafkaMessageFieldV1FW.Builder v1() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (v1RW == null) {
        v1RW = new GrpcKafkaMessageFieldV1FW.Builder();
      }
      return v1RW.wrap(buffer(), offset() + FIELD_OFFSET_V1, newLimit);
    }

    public Builder v1(Consumer<GrpcKafkaMessageFieldV1FW.Builder> mutator) {
      kind(KIND_V1);
      GrpcKafkaMessageFieldV1FW.Builder v1 = v1();
      mutator.accept(v1);
      limit(v1.build().limit());
      return this;
    }

    public Builder v1(GrpcKafkaMessageFieldV1FW field) {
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
