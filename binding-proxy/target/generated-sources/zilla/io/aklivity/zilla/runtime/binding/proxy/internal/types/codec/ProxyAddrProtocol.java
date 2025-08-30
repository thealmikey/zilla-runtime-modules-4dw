// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types.codec;

public enum ProxyAddrProtocol {
  STREAM(1),

  DATAGRAM(2);

  private final int value;

  ProxyAddrProtocol(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ProxyAddrProtocol valueOf(int value) {
    switch (value) {
      case 1: {
        return STREAM;
      }
      case 2: {
        return DATAGRAM;
      }
    }
    return null;
  }
}
