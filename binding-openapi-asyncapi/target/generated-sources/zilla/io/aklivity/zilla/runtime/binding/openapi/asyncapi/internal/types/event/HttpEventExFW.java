// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class HttpEventExFW extends Flyweight {
  public static final HttpEventType KIND_REQUEST_ACCEPTED = HttpEventType.REQUEST_ACCEPTED;

  private final HttpEventTypeFW httpEventTypeRO = new HttpEventTypeFW();

  private HttpRequestAcceptedExFW requestAcceptedRO;

  public HttpEventType kind() {
    return httpEventTypeRO.get();
  }

  public HttpRequestAcceptedExFW requestAccepted() {
    if (requestAcceptedRO == null) {
      requestAcceptedRO = new HttpRequestAcceptedExFW();
    }
    return requestAcceptedRO;
  }

  @Override
  public HttpEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final HttpEventTypeFW httpEventType = httpEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (httpEventType == null) {
      return null;
    }
    switch (kind()) {
      case REQUEST_ACCEPTED: {
        if (requestAccepted().tryWrap(buffer, offset + httpEventType.sizeof(), maxLimit) == null) {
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
  public HttpEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final HttpEventTypeFW httpEventType = httpEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case REQUEST_ACCEPTED: {
        requestAccepted().wrap(buffer, offset + httpEventType.sizeof(), maxLimit);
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
      case REQUEST_ACCEPTED: {
        return requestAccepted().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case REQUEST_ACCEPTED: {
        return String.format("HTTP_EVENT_EX [requestAccepted=%s]", requestAccepted());
      }
      default: {
        return String.format("HTTP_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<HttpEventExFW> {
    private final HttpEventTypeFW.Builder httpEventTypeRW = new HttpEventTypeFW.Builder();

    private HttpRequestAcceptedExFW.Builder requestAcceptedRW;

    public Builder() {
      super(new HttpEventExFW());
    }

    public Builder kind(HttpEventType value) {
      httpEventTypeRW.wrap(buffer(), offset(), maxLimit());
      httpEventTypeRW.set(value);
      limit(httpEventTypeRW.build().limit());
      return this;
    }

    private HttpRequestAcceptedExFW.Builder requestAccepted() {
      if (requestAcceptedRW == null) {
        requestAcceptedRW = new HttpRequestAcceptedExFW.Builder();
      }
      return requestAcceptedRW.wrap(buffer(), offset() + httpEventTypeRW.sizeof(), maxLimit());
    }

    public Builder requestAccepted(Consumer<HttpRequestAcceptedExFW.Builder> mutator) {
      kind(KIND_REQUEST_ACCEPTED);
      HttpRequestAcceptedExFW.Builder requestAccepted = requestAccepted();
      mutator.accept(requestAccepted);
      limit(requestAccepted.build().limit());
      return this;
    }

    public Builder requestAccepted(HttpRequestAcceptedExFW field) {
      kind(KIND_REQUEST_ACCEPTED);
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
