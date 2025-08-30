// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaValueMatchFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_VALUE = 0;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SKIP = 1;

  public static final int FIELD_OFFSET_SKIP = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaValueFW valueRO;

  private KafkaSkipFW skipRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public KafkaValueFW value() {
    if (valueRO == null) {
      valueRO = new KafkaValueFW();
    }
    return valueRO;
  }

  public KafkaSkipFW skip() {
    if (skipRO == null) {
      skipRO = new KafkaSkipFW();
    }
    return skipRO;
  }

  @Override
  public KafkaValueMatchFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_VALUE: {
        if (value().tryWrap(buffer, offset + FIELD_OFFSET_VALUE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SKIP: {
        if (skip().tryWrap(buffer, offset + FIELD_OFFSET_SKIP, maxLimit) == null) {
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
  public KafkaValueMatchFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_VALUE: {
        value().wrap(buffer, offset + FIELD_OFFSET_VALUE, maxLimit);
        break;
      }
      case KIND_SKIP: {
        skip().wrap(buffer, offset + FIELD_OFFSET_SKIP, maxLimit);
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
      case KIND_VALUE: {
        return value().limit();
      }
      case KIND_SKIP: {
        return skip().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_VALUE: {
        return String.format("KAFKA_VALUE_MATCH [value=%s]", value());
      }
      case KIND_SKIP: {
        return String.format("KAFKA_VALUE_MATCH [skip=%s]", skip());
      }
      default: {
        return String.format("KAFKA_VALUE_MATCH [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaValueMatchFW> {
    private KafkaValueFW.Builder valueRW;

    private KafkaSkipFW.Builder skipRW;

    public Builder() {
      super(new KafkaValueMatchFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaValueFW.Builder value() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (valueRW == null) {
        valueRW = new KafkaValueFW.Builder();
      }
      return valueRW.wrap(buffer(), offset() + FIELD_OFFSET_VALUE, newLimit);
    }

    public Builder value(Consumer<KafkaValueFW.Builder> mutator) {
      kind(KIND_VALUE);
      KafkaValueFW.Builder value = value();
      mutator.accept(value);
      limit(value.build().limit());
      return this;
    }

    public Builder value(KafkaValueFW field) {
      kind(KIND_VALUE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaSkipFW.Builder skip() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (skipRW == null) {
        skipRW = new KafkaSkipFW.Builder();
      }
      return skipRW.wrap(buffer(), offset() + FIELD_OFFSET_SKIP, newLimit);
    }

    public Builder skip(Consumer<KafkaSkipFW.Builder> mutator) {
      kind(KIND_SKIP);
      KafkaSkipFW.Builder skip = skip();
      mutator.accept(skip);
      limit(skip.build().limit());
      return this;
    }

    public Builder skip(KafkaSkipFW field) {
      kind(KIND_SKIP);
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
