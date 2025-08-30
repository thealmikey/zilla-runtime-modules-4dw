// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class EngineEventExFW extends Flyweight {
  public static final EngineEventType KIND_CONFIG_WATCHER_FAILED = EngineEventType.CONFIG_WATCHER_FAILED;

  private final EngineEventTypeFW engineEventTypeRO = new EngineEventTypeFW();

  private EngineConfigWatcherFailedExFW configWatcherFailedRO;

  public EngineEventType kind() {
    return engineEventTypeRO.get();
  }

  public EngineConfigWatcherFailedExFW configWatcherFailed() {
    if (configWatcherFailedRO == null) {
      configWatcherFailedRO = new EngineConfigWatcherFailedExFW();
    }
    return configWatcherFailedRO;
  }

  @Override
  public EngineEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final EngineEventTypeFW engineEventType = engineEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (engineEventType == null) {
      return null;
    }
    switch (kind()) {
      case CONFIG_WATCHER_FAILED: {
        if (configWatcherFailed().tryWrap(buffer, offset + engineEventType.sizeof(), maxLimit) == null) {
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
  public EngineEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final EngineEventTypeFW engineEventType = engineEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case CONFIG_WATCHER_FAILED: {
        configWatcherFailed().wrap(buffer, offset + engineEventType.sizeof(), maxLimit);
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
      case CONFIG_WATCHER_FAILED: {
        return configWatcherFailed().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case CONFIG_WATCHER_FAILED: {
        return String.format("ENGINE_EVENT_EX [configWatcherFailed=%s]", configWatcherFailed());
      }
      default: {
        return String.format("ENGINE_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<EngineEventExFW> {
    private final EngineEventTypeFW.Builder engineEventTypeRW = new EngineEventTypeFW.Builder();

    private EngineConfigWatcherFailedExFW.Builder configWatcherFailedRW;

    public Builder() {
      super(new EngineEventExFW());
    }

    public Builder kind(EngineEventType value) {
      engineEventTypeRW.wrap(buffer(), offset(), maxLimit());
      engineEventTypeRW.set(value);
      limit(engineEventTypeRW.build().limit());
      return this;
    }

    private EngineConfigWatcherFailedExFW.Builder configWatcherFailed() {
      if (configWatcherFailedRW == null) {
        configWatcherFailedRW = new EngineConfigWatcherFailedExFW.Builder();
      }
      return configWatcherFailedRW.wrap(buffer(), offset() + engineEventTypeRW.sizeof(), maxLimit());
    }

    public Builder configWatcherFailed(Consumer<EngineConfigWatcherFailedExFW.Builder> mutator) {
      kind(KIND_CONFIG_WATCHER_FAILED);
      EngineConfigWatcherFailedExFW.Builder configWatcherFailed = configWatcherFailed();
      mutator.accept(configWatcherFailed);
      limit(configWatcherFailed.build().limit());
      return this;
    }

    public Builder configWatcherFailed(EngineConfigWatcherFailedExFW field) {
      kind(KIND_CONFIG_WATCHER_FAILED);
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
