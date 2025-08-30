// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

public enum ProxySecureInfoType {
  VERSION(33),

  NAME(34),

  CIPHER(35),

  SIGNATURE(36),

  KEY(37);

  private final int value;

  ProxySecureInfoType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ProxySecureInfoType valueOf(int value) {
    switch (value) {
      case 33: {
        return VERSION;
      }
      case 34: {
        return NAME;
      }
      case 35: {
        return CIPHER;
      }
      case 36: {
        return SIGNATURE;
      }
      case 37: {
        return KEY;
      }
    }
    return null;
  }
}
