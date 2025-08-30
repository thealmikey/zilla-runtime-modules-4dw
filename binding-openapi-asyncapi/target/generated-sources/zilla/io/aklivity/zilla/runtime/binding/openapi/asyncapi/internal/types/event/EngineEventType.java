// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

public enum EngineEventType {
  CONFIG_WATCHER_FAILED(1);

  private final int value;

  EngineEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static EngineEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return CONFIG_WATCHER_FAILED;
      }
    }
    return null;
  }
}
