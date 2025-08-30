// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

public enum ProxyInfoType {
  ALPN(1),

  AUTHORITY(2),

  IDENTITY(5),

  SECURE(32),

  NAMESPACE(48);

  private final int value;

  ProxyInfoType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ProxyInfoType valueOf(int value) {
    switch (value) {
      case 1: {
        return ALPN;
      }
      case 2: {
        return AUTHORITY;
      }
      case 5: {
        return IDENTITY;
      }
      case 32: {
        return SECURE;
      }
      case 48: {
        return NAMESPACE;
      }
    }
    return null;
  }
}
