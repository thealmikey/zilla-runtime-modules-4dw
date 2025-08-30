// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

public enum HttpEventType {
  REQUEST_ACCEPTED(1);

  private final int value;

  HttpEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static HttpEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return REQUEST_ACCEPTED;
      }
    }
    return null;
  }
}
