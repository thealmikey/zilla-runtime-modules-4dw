// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types;

public enum ProxyAddressFamily {
  INET,

  INET4,

  INET6,

  UNIX,

  NONE;

  public static ProxyAddressFamily valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return INET;
      }
      case 1: {
        return INET4;
      }
      case 2: {
        return INET6;
      }
      case 3: {
        return UNIX;
      }
      case 4: {
        return NONE;
      }
    }
    return null;
  }
}
