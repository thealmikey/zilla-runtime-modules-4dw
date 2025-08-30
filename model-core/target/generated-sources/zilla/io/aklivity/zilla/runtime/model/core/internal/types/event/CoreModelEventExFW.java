// TODO: license
package io.aklivity.zilla.runtime.model.core.internal.types.event;

import io.aklivity.zilla.runtime.model.core.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class CoreModelEventExFW extends Flyweight {
  public static final CoreModelEventType KIND_VALIDATION_FAILED = CoreModelEventType.VALIDATION_FAILED;

  private final CoreModelEventTypeFW coreModelEventTypeRO = new CoreModelEventTypeFW();

  private CoreModelValidationFailedExFW validationFailedRO;

  public CoreModelEventType kind() {
    return coreModelEventTypeRO.get();
  }

  public CoreModelValidationFailedExFW validationFailed() {
    if (validationFailedRO == null) {
      validationFailedRO = new CoreModelValidationFailedExFW();
    }
    return validationFailedRO;
  }

  @Override
  public CoreModelEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final CoreModelEventTypeFW coreModelEventType = coreModelEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (coreModelEventType == null) {
      return null;
    }
    switch (kind()) {
      case VALIDATION_FAILED: {
        if (validationFailed().tryWrap(buffer, offset + coreModelEventType.sizeof(), maxLimit) == null) {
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
  public CoreModelEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final CoreModelEventTypeFW coreModelEventType = coreModelEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case VALIDATION_FAILED: {
        validationFailed().wrap(buffer, offset + coreModelEventType.sizeof(), maxLimit);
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
        return String.format("CORE_MODEL_EVENT_EX [validationFailed=%s]", validationFailed());
      }
      default: {
        return String.format("CORE_MODEL_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<CoreModelEventExFW> {
    private final CoreModelEventTypeFW.Builder coreModelEventTypeRW = new CoreModelEventTypeFW.Builder();

    private CoreModelValidationFailedExFW.Builder validationFailedRW;

    public Builder() {
      super(new CoreModelEventExFW());
    }

    public Builder kind(CoreModelEventType value) {
      coreModelEventTypeRW.wrap(buffer(), offset(), maxLimit());
      coreModelEventTypeRW.set(value);
      limit(coreModelEventTypeRW.build().limit());
      return this;
    }

    private CoreModelValidationFailedExFW.Builder validationFailed() {
      if (validationFailedRW == null) {
        validationFailedRW = new CoreModelValidationFailedExFW.Builder();
      }
      return validationFailedRW.wrap(buffer(), offset() + coreModelEventTypeRW.sizeof(), maxLimit());
    }

    public Builder validationFailed(Consumer<CoreModelValidationFailedExFW.Builder> mutator) {
      kind(KIND_VALIDATION_FAILED);
      CoreModelValidationFailedExFW.Builder validationFailed = validationFailed();
      mutator.accept(validationFailed);
      limit(validationFailed.build().limit());
      return this;
    }

    public Builder validationFailed(CoreModelValidationFailedExFW field) {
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
