// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.event;

public enum TlsEventType {
  TLS_FAILED(1),

  TLS_PROTOCOL_REJECTED(2),

  TLS_KEY_REJECTED(3),

  TLS_PEER_NOT_VERIFIED(4),

  TLS_HANDSHAKE_FAILED(5);

  private final int value;

  TlsEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static TlsEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return TLS_FAILED;
      }
      case 2: {
        return TLS_PROTOCOL_REJECTED;
      }
      case 3: {
        return TLS_KEY_REJECTED;
      }
      case 4: {
        return TLS_PEER_NOT_VERIFIED;
      }
      case 5: {
        return TLS_HANDSHAKE_FAILED;
      }
    }
    return null;
  }
}
