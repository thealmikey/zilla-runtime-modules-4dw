// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaEventExFW extends Flyweight {
  public static final KafkaEventType KIND_AUTHORIZATION_FAILED = KafkaEventType.AUTHORIZATION_FAILED;

  public static final KafkaEventType KIND_API_VERSION_REJECTED = KafkaEventType.API_VERSION_REJECTED;

  public static final KafkaEventType KIND_CLUSTER_AUTHORIZATION_FAILED = KafkaEventType.CLUSTER_AUTHORIZATION_FAILED;

  private final KafkaEventTypeFW kafkaEventTypeRO = new KafkaEventTypeFW();

  private KafkaAuthorizationFailedExFW authorizationFailedRO;

  private KafkaApiVersionRejectedExFW apiVersionRejectedRO;

  private KafkaClusterAuthorizationFailedExFW clusterAuthorizationFailedRO;

  public KafkaEventType kind() {
    return kafkaEventTypeRO.get();
  }

  public KafkaAuthorizationFailedExFW authorizationFailed() {
    if (authorizationFailedRO == null) {
      authorizationFailedRO = new KafkaAuthorizationFailedExFW();
    }
    return authorizationFailedRO;
  }

  public KafkaApiVersionRejectedExFW apiVersionRejected() {
    if (apiVersionRejectedRO == null) {
      apiVersionRejectedRO = new KafkaApiVersionRejectedExFW();
    }
    return apiVersionRejectedRO;
  }

  public KafkaClusterAuthorizationFailedExFW clusterAuthorizationFailed() {
    if (clusterAuthorizationFailedRO == null) {
      clusterAuthorizationFailedRO = new KafkaClusterAuthorizationFailedExFW();
    }
    return clusterAuthorizationFailedRO;
  }

  @Override
  public KafkaEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final KafkaEventTypeFW kafkaEventType = kafkaEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (kafkaEventType == null) {
      return null;
    }
    switch (kind()) {
      case AUTHORIZATION_FAILED: {
        if (authorizationFailed().tryWrap(buffer, offset + kafkaEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case API_VERSION_REJECTED: {
        if (apiVersionRejected().tryWrap(buffer, offset + kafkaEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case CLUSTER_AUTHORIZATION_FAILED: {
        if (clusterAuthorizationFailed().tryWrap(buffer, offset + kafkaEventType.sizeof(), maxLimit) == null) {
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
  public KafkaEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final KafkaEventTypeFW kafkaEventType = kafkaEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case AUTHORIZATION_FAILED: {
        authorizationFailed().wrap(buffer, offset + kafkaEventType.sizeof(), maxLimit);
        break;
      }
      case API_VERSION_REJECTED: {
        apiVersionRejected().wrap(buffer, offset + kafkaEventType.sizeof(), maxLimit);
        break;
      }
      case CLUSTER_AUTHORIZATION_FAILED: {
        clusterAuthorizationFailed().wrap(buffer, offset + kafkaEventType.sizeof(), maxLimit);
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
      case API_VERSION_REJECTED: {
        return apiVersionRejected().limit();
      }
      case CLUSTER_AUTHORIZATION_FAILED: {
        return clusterAuthorizationFailed().limit();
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
        return String.format("KAFKA_EVENT_EX [authorizationFailed=%s]", authorizationFailed());
      }
      case API_VERSION_REJECTED: {
        return String.format("KAFKA_EVENT_EX [apiVersionRejected=%s]", apiVersionRejected());
      }
      case CLUSTER_AUTHORIZATION_FAILED: {
        return String.format("KAFKA_EVENT_EX [clusterAuthorizationFailed=%s]", clusterAuthorizationFailed());
      }
      default: {
        return String.format("KAFKA_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaEventExFW> {
    private final KafkaEventTypeFW.Builder kafkaEventTypeRW = new KafkaEventTypeFW.Builder();

    private KafkaAuthorizationFailedExFW.Builder authorizationFailedRW;

    private KafkaApiVersionRejectedExFW.Builder apiVersionRejectedRW;

    private KafkaClusterAuthorizationFailedExFW.Builder clusterAuthorizationFailedRW;

    public Builder() {
      super(new KafkaEventExFW());
    }

    public Builder kind(KafkaEventType value) {
      kafkaEventTypeRW.wrap(buffer(), offset(), maxLimit());
      kafkaEventTypeRW.set(value);
      limit(kafkaEventTypeRW.build().limit());
      return this;
    }

    private KafkaAuthorizationFailedExFW.Builder authorizationFailed() {
      if (authorizationFailedRW == null) {
        authorizationFailedRW = new KafkaAuthorizationFailedExFW.Builder();
      }
      return authorizationFailedRW.wrap(buffer(), offset() + kafkaEventTypeRW.sizeof(), maxLimit());
    }

    public Builder authorizationFailed(Consumer<KafkaAuthorizationFailedExFW.Builder> mutator) {
      kind(KIND_AUTHORIZATION_FAILED);
      KafkaAuthorizationFailedExFW.Builder authorizationFailed = authorizationFailed();
      mutator.accept(authorizationFailed);
      limit(authorizationFailed.build().limit());
      return this;
    }

    public Builder authorizationFailed(KafkaAuthorizationFailedExFW field) {
      kind(KIND_AUTHORIZATION_FAILED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaApiVersionRejectedExFW.Builder apiVersionRejected() {
      if (apiVersionRejectedRW == null) {
        apiVersionRejectedRW = new KafkaApiVersionRejectedExFW.Builder();
      }
      return apiVersionRejectedRW.wrap(buffer(), offset() + kafkaEventTypeRW.sizeof(), maxLimit());
    }

    public Builder apiVersionRejected(Consumer<KafkaApiVersionRejectedExFW.Builder> mutator) {
      kind(KIND_API_VERSION_REJECTED);
      KafkaApiVersionRejectedExFW.Builder apiVersionRejected = apiVersionRejected();
      mutator.accept(apiVersionRejected);
      limit(apiVersionRejected.build().limit());
      return this;
    }

    public Builder apiVersionRejected(KafkaApiVersionRejectedExFW field) {
      kind(KIND_API_VERSION_REJECTED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaClusterAuthorizationFailedExFW.Builder clusterAuthorizationFailed() {
      if (clusterAuthorizationFailedRW == null) {
        clusterAuthorizationFailedRW = new KafkaClusterAuthorizationFailedExFW.Builder();
      }
      return clusterAuthorizationFailedRW.wrap(buffer(), offset() + kafkaEventTypeRW.sizeof(), maxLimit());
    }

    public Builder clusterAuthorizationFailed(
        Consumer<KafkaClusterAuthorizationFailedExFW.Builder> mutator) {
      kind(KIND_CLUSTER_AUTHORIZATION_FAILED);
      KafkaClusterAuthorizationFailedExFW.Builder clusterAuthorizationFailed = clusterAuthorizationFailed();
      mutator.accept(clusterAuthorizationFailed);
      limit(clusterAuthorizationFailed.build().limit());
      return this;
    }

    public Builder clusterAuthorizationFailed(KafkaClusterAuthorizationFailedExFW field) {
      kind(KIND_CLUSTER_AUTHORIZATION_FAILED);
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
