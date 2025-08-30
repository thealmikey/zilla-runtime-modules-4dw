// TODO: license
package io.aklivity.zilla.runtime.model.avro.internal.types.event;

import io.aklivity.zilla.runtime.model.avro.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AvroModelEventExFW extends Flyweight {
  public static final AvroModelEventType KIND_VALIDATION_FAILED = AvroModelEventType.VALIDATION_FAILED;

  private final AvroModelEventTypeFW avroModelEventTypeRO = new AvroModelEventTypeFW();

  private AvroModelValidationFailedExFW validationFailedRO;

  public AvroModelEventType kind() {
    return avroModelEventTypeRO.get();
  }

  public AvroModelValidationFailedExFW validationFailed() {
    if (validationFailedRO == null) {
      validationFailedRO = new AvroModelValidationFailedExFW();
    }
    return validationFailedRO;
  }

  @Override
  public AvroModelEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final AvroModelEventTypeFW avroModelEventType = avroModelEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (avroModelEventType == null) {
      return null;
    }
    switch (kind()) {
      case VALIDATION_FAILED: {
        if (validationFailed().tryWrap(buffer, offset + avroModelEventType.sizeof(), maxLimit) == null) {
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
  public AvroModelEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final AvroModelEventTypeFW avroModelEventType = avroModelEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case VALIDATION_FAILED: {
        validationFailed().wrap(buffer, offset + avroModelEventType.sizeof(), maxLimit);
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
        return String.format("AVRO_MODEL_EVENT_EX [validationFailed=%s]", validationFailed());
      }
      default: {
        return String.format("AVRO_MODEL_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<AvroModelEventExFW> {
    private final AvroModelEventTypeFW.Builder avroModelEventTypeRW = new AvroModelEventTypeFW.Builder();

    private AvroModelValidationFailedExFW.Builder validationFailedRW;

    public Builder() {
      super(new AvroModelEventExFW());
    }

    public Builder kind(AvroModelEventType value) {
      avroModelEventTypeRW.wrap(buffer(), offset(), maxLimit());
      avroModelEventTypeRW.set(value);
      limit(avroModelEventTypeRW.build().limit());
      return this;
    }

    private AvroModelValidationFailedExFW.Builder validationFailed() {
      if (validationFailedRW == null) {
        validationFailedRW = new AvroModelValidationFailedExFW.Builder();
      }
      return validationFailedRW.wrap(buffer(), offset() + avroModelEventTypeRW.sizeof(), maxLimit());
    }

    public Builder validationFailed(Consumer<AvroModelValidationFailedExFW.Builder> mutator) {
      kind(KIND_VALIDATION_FAILED);
      AvroModelValidationFailedExFW.Builder validationFailed = validationFailed();
      mutator.accept(validationFailed);
      limit(validationFailed.build().limit());
      return this;
    }

    public Builder validationFailed(AvroModelValidationFailedExFW field) {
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
