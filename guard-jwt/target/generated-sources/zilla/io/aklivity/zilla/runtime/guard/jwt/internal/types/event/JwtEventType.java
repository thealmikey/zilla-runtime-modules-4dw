// TODO: license
package io.aklivity.zilla.runtime.guard.jwt.internal.types.event;

public enum JwtEventType {
  AUTHORIZATION_FAILED(1);

  private final int value;

  JwtEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static JwtEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return AUTHORIZATION_FAILED;
      }
    }
    return null;
  }
}
