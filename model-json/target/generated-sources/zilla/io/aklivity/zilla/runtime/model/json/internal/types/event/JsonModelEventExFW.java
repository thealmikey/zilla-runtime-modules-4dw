// TODO: license
package io.aklivity.zilla.runtime.model.json.internal.types.event;

import io.aklivity.zilla.runtime.model.json.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class JsonModelEventExFW extends Flyweight {
  public static final JsonModelEventType KIND_VALIDATION_FAILED = JsonModelEventType.VALIDATION_FAILED;

  private final JsonModelEventTypeFW jsonModelEventTypeRO = new JsonModelEventTypeFW();

  private JsonModelValidationFailedExFW validationFailedRO;

  public JsonModelEventType kind() {
    return jsonModelEventTypeRO.get();
  }

  public JsonModelValidationFailedExFW validationFailed() {
    if (validationFailedRO == null) {
      validationFailedRO = new JsonModelValidationFailedExFW();
    }
    return validationFailedRO;
  }

  @Override
  public JsonModelEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final JsonModelEventTypeFW jsonModelEventType = jsonModelEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (jsonModelEventType == null) {
      return null;
    }
    switch (kind()) {
      case VALIDATION_FAILED: {
        if (validationFailed().tryWrap(buffer, offset + jsonModelEventType.sizeof(), maxLimit) == null) {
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
  public JsonModelEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final JsonModelEventTypeFW jsonModelEventType = jsonModelEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case VALIDATION_FAILED: {
        validationFailed().wrap(buffer, offset + jsonModelEventType.sizeof(), maxLimit);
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
        return String.format("JSON_MODEL_EVENT_EX [validationFailed=%s]", validationFailed());
      }
      default: {
        return String.format("JSON_MODEL_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<JsonModelEventExFW> {
    private final JsonModelEventTypeFW.Builder jsonModelEventTypeRW = new JsonModelEventTypeFW.Builder();

    private JsonModelValidationFailedExFW.Builder validationFailedRW;

    public Builder() {
      super(new JsonModelEventExFW());
    }

    public Builder kind(JsonModelEventType value) {
      jsonModelEventTypeRW.wrap(buffer(), offset(), maxLimit());
      jsonModelEventTypeRW.set(value);
      limit(jsonModelEventTypeRW.build().limit());
      return this;
    }

    private JsonModelValidationFailedExFW.Builder validationFailed() {
      if (validationFailedRW == null) {
        validationFailedRW = new JsonModelValidationFailedExFW.Builder();
      }
      return validationFailedRW.wrap(buffer(), offset() + jsonModelEventTypeRW.sizeof(), maxLimit());
    }

    public Builder validationFailed(Consumer<JsonModelValidationFailedExFW.Builder> mutator) {
      kind(KIND_VALIDATION_FAILED);
      JsonModelValidationFailedExFW.Builder validationFailed = validationFailed();
      mutator.accept(validationFailed);
      limit(validationFailed.build().limit());
      return this;
    }

    public Builder validationFailed(JsonModelValidationFailedExFW field) {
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
