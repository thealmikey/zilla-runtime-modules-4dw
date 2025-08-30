// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types;

public enum ProxyAddressProtocol {
  STREAM,

  DATAGRAM;

  public static ProxyAddressProtocol valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return STREAM;
      }
      case 1: {
        return DATAGRAM;
      }
    }
    return null;
  }
}
