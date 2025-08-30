// TODO: license
package io.aklivity.zilla.runtime.guard.jwt.internal.types.event;

import io.aklivity.zilla.runtime.guard.jwt.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class JwtEventExFW extends Flyweight {
  public static final JwtEventType KIND_AUTHORIZATION_FAILED = JwtEventType.AUTHORIZATION_FAILED;

  private final JwtEventTypeFW jwtEventTypeRO = new JwtEventTypeFW();

  private JwtAuthorizationFailedExFW authorizationFailedRO;

  public JwtEventType kind() {
    return jwtEventTypeRO.get();
  }

  public JwtAuthorizationFailedExFW authorizationFailed() {
    if (authorizationFailedRO == null) {
      authorizationFailedRO = new JwtAuthorizationFailedExFW();
    }
    return authorizationFailedRO;
  }

  @Override
  public JwtEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final JwtEventTypeFW jwtEventType = jwtEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (jwtEventType == null) {
      return null;
    }
    switch (kind()) {
      case AUTHORIZATION_FAILED: {
        if (authorizationFailed().tryWrap(buffer, offset + jwtEventType.sizeof(), maxLimit) == null) {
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
  public JwtEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final JwtEventTypeFW jwtEventType = jwtEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case AUTHORIZATION_FAILED: {
        authorizationFailed().wrap(buffer, offset + jwtEventType.sizeof(), maxLimit);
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
      case AUTHORIZATION_FAILED: {
        return authorizationFailed().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case AUTHORIZATION_FAILED: {
        return String.format("JWT_EVENT_EX [authorizationFailed=%s]", authorizationFailed());
      }
      default: {
        return String.format("JWT_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<JwtEventExFW> {
    private final JwtEventTypeFW.Builder jwtEventTypeRW = new JwtEventTypeFW.Builder();

    private JwtAuthorizationFailedExFW.Builder authorizationFailedRW;

    public Builder() {
      super(new JwtEventExFW());
    }

    public Builder kind(JwtEventType value) {
      jwtEventTypeRW.wrap(buffer(), offset(), maxLimit());
      jwtEventTypeRW.set(value);
      limit(jwtEventTypeRW.build().limit());
      return this;
    }

    private JwtAuthorizationFailedExFW.Builder authorizationFailed() {
      if (authorizationFailedRW == null) {
        authorizationFailedRW = new JwtAuthorizationFailedExFW.Builder();
      }
      return authorizationFailedRW.wrap(buffer(), offset() + jwtEventTypeRW.sizeof(), maxLimit());
    }

    public Builder authorizationFailed(Consumer<JwtAuthorizationFailedExFW.Builder> mutator) {
      kind(KIND_AUTHORIZATION_FAILED);
      JwtAuthorizationFailedExFW.Builder authorizationFailed = authorizationFailed();
      mutator.accept(authorizationFailed);
      limit(authorizationFailed.build().limit());
      return this;
    }

    public Builder authorizationFailed(JwtAuthorizationFailedExFW field) {
      kind(KIND_AUTHORIZATION_FAILED);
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
