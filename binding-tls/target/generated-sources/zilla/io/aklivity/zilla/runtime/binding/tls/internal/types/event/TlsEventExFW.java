// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.event;

import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.tls.internal.types.stream.ExtensionFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsEventExFW extends Flyweight {
  public static final TlsEventType KIND_TLS_FAILED = TlsEventType.TLS_FAILED;

  public static final TlsEventType KIND_TLS_PROTOCOL_REJECTED = TlsEventType.TLS_PROTOCOL_REJECTED;

  public static final TlsEventType KIND_TLS_KEY_REJECTED = TlsEventType.TLS_KEY_REJECTED;

  public static final TlsEventType KIND_TLS_PEER_NOT_VERIFIED = TlsEventType.TLS_PEER_NOT_VERIFIED;

  public static final TlsEventType KIND_TLS_HANDSHAKE_FAILED = TlsEventType.TLS_HANDSHAKE_FAILED;

  private final TlsEventTypeFW tlsEventTypeRO = new TlsEventTypeFW();

  private ExtensionFW tlsFailedRO;

  private ExtensionFW tlsProtocolRejectedRO;

  private ExtensionFW tlsKeyRejectedRO;

  private ExtensionFW tlsPeerNotVerifiedRO;

  private ExtensionFW tlsHandshakeFailedRO;

  public TlsEventType kind() {
    return tlsEventTypeRO.get();
  }

  public ExtensionFW tlsFailed() {
    if (tlsFailedRO == null) {
      tlsFailedRO = new ExtensionFW();
    }
    return tlsFailedRO;
  }

  public ExtensionFW tlsProtocolRejected() {
    if (tlsProtocolRejectedRO == null) {
      tlsProtocolRejectedRO = new ExtensionFW();
    }
    return tlsProtocolRejectedRO;
  }

  public ExtensionFW tlsKeyRejected() {
    if (tlsKeyRejectedRO == null) {
      tlsKeyRejectedRO = new ExtensionFW();
    }
    return tlsKeyRejectedRO;
  }

  public ExtensionFW tlsPeerNotVerified() {
    if (tlsPeerNotVerifiedRO == null) {
      tlsPeerNotVerifiedRO = new ExtensionFW();
    }
    return tlsPeerNotVerifiedRO;
  }

  public ExtensionFW tlsHandshakeFailed() {
    if (tlsHandshakeFailedRO == null) {
      tlsHandshakeFailedRO = new ExtensionFW();
    }
    return tlsHandshakeFailedRO;
  }

  @Override
  public TlsEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final TlsEventTypeFW tlsEventType = tlsEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (tlsEventType == null) {
      return null;
    }
    switch (kind()) {
      case TLS_FAILED: {
        if (tlsFailed().tryWrap(buffer, offset + tlsEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case TLS_PROTOCOL_REJECTED: {
        if (tlsProtocolRejected().tryWrap(buffer, offset + tlsEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case TLS_KEY_REJECTED: {
        if (tlsKeyRejected().tryWrap(buffer, offset + tlsEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case TLS_PEER_NOT_VERIFIED: {
        if (tlsPeerNotVerified().tryWrap(buffer, offset + tlsEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case TLS_HANDSHAKE_FAILED: {
        if (tlsHandshakeFailed().tryWrap(buffer, offset + tlsEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public TlsEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final TlsEventTypeFW tlsEventType = tlsEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case TLS_FAILED: {
        tlsFailed().wrap(buffer, offset + tlsEventType.sizeof(), maxLimit);
        break;
      }
      case TLS_PROTOCOL_REJECTED: {
        tlsProtocolRejected().wrap(buffer, offset + tlsEventType.sizeof(), maxLimit);
        break;
      }
      case TLS_KEY_REJECTED: {
        tlsKeyRejected().wrap(buffer, offset + tlsEventType.sizeof(), maxLimit);
        break;
      }
      case TLS_PEER_NOT_VERIFIED: {
        tlsPeerNotVerified().wrap(buffer, offset + tlsEventType.sizeof(), maxLimit);
        break;
      }
      case TLS_HANDSHAKE_FAILED: {
        tlsHandshakeFailed().wrap(buffer, offset + tlsEventType.sizeof(), maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case TLS_FAILED: {
        return tlsFailed().limit();
      }
      case TLS_PROTOCOL_REJECTED: {
        return tlsProtocolRejected().limit();
      }
      case TLS_KEY_REJECTED: {
        return tlsKeyRejected().limit();
      }
      case TLS_PEER_NOT_VERIFIED: {
        return tlsPeerNotVerified().limit();
      }
      case TLS_HANDSHAKE_FAILED: {
        return tlsHandshakeFailed().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case TLS_FAILED: {
        return String.format("TLS_EVENT_EX [tlsFailed=%s]", tlsFailed());
      }
      case TLS_PROTOCOL_REJECTED: {
        return String.format("TLS_EVENT_EX [tlsProtocolRejected=%s]", tlsProtocolRejected());
      }
      case TLS_KEY_REJECTED: {
        return String.format("TLS_EVENT_EX [tlsKeyRejected=%s]", tlsKeyRejected());
      }
      case TLS_PEER_NOT_VERIFIED: {
        return String.format("TLS_EVENT_EX [tlsPeerNotVerified=%s]", tlsPeerNotVerified());
      }
      case TLS_HANDSHAKE_FAILED: {
        return String.format("TLS_EVENT_EX [tlsHandshakeFailed=%s]", tlsHandshakeFailed());
      }
      default: {
        return String.format("TLS_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<TlsEventExFW> {
    private final TlsEventTypeFW.Builder tlsEventTypeRW = new TlsEventTypeFW.Builder();

    private ExtensionFW.Builder tlsFailedRW;

    private ExtensionFW.Builder tlsProtocolRejectedRW;

    private ExtensionFW.Builder tlsKeyRejectedRW;

    private ExtensionFW.Builder tlsPeerNotVerifiedRW;

    private ExtensionFW.Builder tlsHandshakeFailedRW;

    public Builder() {
      super(new TlsEventExFW());
    }

    public Builder kind(TlsEventType value) {
      tlsEventTypeRW.wrap(buffer(), offset(), maxLimit());
      tlsEventTypeRW.set(value);
      limit(tlsEventTypeRW.build().limit());
      return this;
    }

    private ExtensionFW.Builder tlsFailed() {
      if (tlsFailedRW == null) {
        tlsFailedRW = new ExtensionFW.Builder();
      }
      return tlsFailedRW.wrap(buffer(), offset() + tlsEventTypeRW.sizeof(), maxLimit());
    }

    public Builder tlsFailed(Consumer<ExtensionFW.Builder> mutator) {
      kind(KIND_TLS_FAILED);
      ExtensionFW.Builder tlsFailed = tlsFailed();
      mutator.accept(tlsFailed);
      limit(tlsFailed.build().limit());
      return this;
    }

    public Builder tlsFailed(ExtensionFW field) {
      kind(KIND_TLS_FAILED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ExtensionFW.Builder tlsProtocolRejected() {
      if (tlsProtocolRejectedRW == null) {
        tlsProtocolRejectedRW = new ExtensionFW.Builder();
      }
      return tlsProtocolRejectedRW.wrap(buffer(), offset() + tlsEventTypeRW.sizeof(), maxLimit());
    }

    public Builder tlsProtocolRejected(Consumer<ExtensionFW.Builder> mutator) {
      kind(KIND_TLS_PROTOCOL_REJECTED);
      ExtensionFW.Builder tlsProtocolRejected = tlsProtocolRejected();
      mutator.accept(tlsProtocolRejected);
      limit(tlsProtocolRejected.build().limit());
      return this;
    }

    public Builder tlsProtocolRejected(ExtensionFW field) {
      kind(KIND_TLS_PROTOCOL_REJECTED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ExtensionFW.Builder tlsKeyRejected() {
      if (tlsKeyRejectedRW == null) {
        tlsKeyRejectedRW = new ExtensionFW.Builder();
      }
      return tlsKeyRejectedRW.wrap(buffer(), offset() + tlsEventTypeRW.sizeof(), maxLimit());
    }

    public Builder tlsKeyRejected(Consumer<ExtensionFW.Builder> mutator) {
      kind(KIND_TLS_KEY_REJECTED);
      ExtensionFW.Builder tlsKeyRejected = tlsKeyRejected();
      mutator.accept(tlsKeyRejected);
      limit(tlsKeyRejected.build().limit());
      return this;
    }

    public Builder tlsKeyRejected(ExtensionFW field) {
      kind(KIND_TLS_KEY_REJECTED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ExtensionFW.Builder tlsPeerNotVerified() {
      if (tlsPeerNotVerifiedRW == null) {
        tlsPeerNotVerifiedRW = new ExtensionFW.Builder();
      }
      return tlsPeerNotVerifiedRW.wrap(buffer(), offset() + tlsEventTypeRW.sizeof(), maxLimit());
    }

    public Builder tlsPeerNotVerified(Consumer<ExtensionFW.Builder> mutator) {
      kind(KIND_TLS_PEER_NOT_VERIFIED);
      ExtensionFW.Builder tlsPeerNotVerified = tlsPeerNotVerified();
      mutator.accept(tlsPeerNotVerified);
      limit(tlsPeerNotVerified.build().limit());
      return this;
    }

    public Builder tlsPeerNotVerified(ExtensionFW field) {
      kind(KIND_TLS_PEER_NOT_VERIFIED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ExtensionFW.Builder tlsHandshakeFailed() {
      if (tlsHandshakeFailedRW == null) {
        tlsHandshakeFailedRW = new ExtensionFW.Builder();
      }
      return tlsHandshakeFailedRW.wrap(buffer(), offset() + tlsEventTypeRW.sizeof(), maxLimit());
    }

    public Builder tlsHandshakeFailed(Consumer<ExtensionFW.Builder> mutator) {
      kind(KIND_TLS_HANDSHAKE_FAILED);
      ExtensionFW.Builder tlsHandshakeFailed = tlsHandshakeFailed();
      mutator.accept(tlsHandshakeFailed);
      limit(tlsHandshakeFailed.build().limit());
      return this;
    }

    public Builder tlsHandshakeFailed(ExtensionFW field) {
      kind(KIND_TLS_HANDSHAKE_FAILED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
