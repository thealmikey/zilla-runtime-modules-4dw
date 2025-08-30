// TODO: license
package io.aklivity.zilla.runtime.model.protobuf.internal.types.event;

import io.aklivity.zilla.runtime.model.protobuf.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProtobufModelEventExFW extends Flyweight {
  public static final ProtobufModelEventType KIND_VALIDATION_FAILED = ProtobufModelEventType.VALIDATION_FAILED;

  private final ProtobufModelEventTypeFW protobufModelEventTypeRO = new ProtobufModelEventTypeFW();

  private ProtobufModelValidationFailedExFW validationFailedRO;

  public ProtobufModelEventType kind() {
    return protobufModelEventTypeRO.get();
  }

  public ProtobufModelValidationFailedExFW validationFailed() {
    if (validationFailedRO == null) {
      validationFailedRO = new ProtobufModelValidationFailedExFW();
    }
    return validationFailedRO;
  }

  @Override
  public ProtobufModelEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final ProtobufModelEventTypeFW protobufModelEventType = protobufModelEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (protobufModelEventType == null) {
      return null;
    }
    switch (kind()) {
      case VALIDATION_FAILED: {
        if (validationFailed().tryWrap(buffer, offset + protobufModelEventType.sizeof(), maxLimit) == null) {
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
  public ProtobufModelEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final ProtobufModelEventTypeFW protobufModelEventType = protobufModelEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case VALIDATION_FAILED: {
        validationFailed().wrap(buffer, offset + protobufModelEventType.sizeof(), maxLimit);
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
      case VALIDATION_FAILED: {
        return validationFailed().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case VALIDATION_FAILED: {
        return String.format("PROTOBUF_MODEL_EVENT_EX [validationFailed=%s]", validationFailed());
      }
      default: {
        return String.format("PROTOBUF_MODEL_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<ProtobufModelEventExFW> {
    private final ProtobufModelEventTypeFW.Builder protobufModelEventTypeRW = new ProtobufModelEventTypeFW.Builder();

    private ProtobufModelValidationFailedExFW.Builder validationFailedRW;

    public Builder() {
      super(new ProtobufModelEventExFW());
    }

    public Builder kind(ProtobufModelEventType value) {
      protobufModelEventTypeRW.wrap(buffer(), offset(), maxLimit());
      protobufModelEventTypeRW.set(value);
      limit(protobufModelEventTypeRW.build().limit());
      return this;
    }

    private ProtobufModelValidationFailedExFW.Builder validationFailed() {
      if (validationFailedRW == null) {
        validationFailedRW = new ProtobufModelValidationFailedExFW.Builder();
      }
      return validationFailedRW.wrap(buffer(), offset() + protobufModelEventTypeRW.sizeof(), maxLimit());
    }

    public Builder validationFailed(Consumer<ProtobufModelValidationFailedExFW.Builder> mutator) {
      kind(KIND_VALIDATION_FAILED);
      ProtobufModelValidationFailedExFW.Builder validationFailed = validationFailed();
      mutator.accept(validationFailed);
      limit(validationFailed.build().limit());
      return this;
    }

    public Builder validationFailed(ProtobufModelValidationFailedExFW field) {
      kind(KIND_VALIDATION_FAILED);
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
