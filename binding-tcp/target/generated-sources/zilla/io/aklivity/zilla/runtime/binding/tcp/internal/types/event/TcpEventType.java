// TODO: license
package io.aklivity.zilla.runtime.binding.tcp.internal.types.event;

public enum TcpEventType {
  DNS_FAILED(1);

  private final int value;

  TcpEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static TcpEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return DNS_FAILED;
      }
    }
    return null;
  }
}
