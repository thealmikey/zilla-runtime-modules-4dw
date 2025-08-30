// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types.codec;

public enum ProxyAddrFamily {
  INET4(1),

  INET6(2),

  UNIX(3);

  private final int value;

  ProxyAddrFamily(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ProxyAddrFamily valueOf(int value) {
    switch (value) {
      case 1: {
        return INET4;
      }
      case 2: {
        return INET6;
      }
      case 3: {
        return UNIX;
      }
    }
    return null;
  }
}
