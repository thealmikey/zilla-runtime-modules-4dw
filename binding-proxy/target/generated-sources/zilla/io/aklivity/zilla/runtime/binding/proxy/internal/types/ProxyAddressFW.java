// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyAddressFW extends Flyweight {
  public static final ProxyAddressFamily KIND_INET = ProxyAddressFamily.INET;

  public static final ProxyAddressFamily KIND_INET4 = ProxyAddressFamily.INET4;

  public static final ProxyAddressFamily KIND_INET6 = ProxyAddressFamily.INET6;

  public static final ProxyAddressFamily KIND_UNIX = ProxyAddressFamily.UNIX;

  public static final ProxyAddressFamily KIND_NONE = ProxyAddressFamily.NONE;

  private final ProxyAddressFamilyFW proxyAddressFamilyRO = new ProxyAddressFamilyFW();

  private ProxyAddressInetFW inetRO;

  private ProxyAddressInet4FW inet4RO;

  private ProxyAddressInet6FW inet6RO;

  private ProxyAddressUnixFW unixRO;

  private ProxyAddressNoneFW noneRO;

  public ProxyAddressFamily kind() {
    return proxyAddressFamilyRO.get();
  }

  public ProxyAddressInetFW inet() {
    if (inetRO == null) {
      inetRO = new ProxyAddressInetFW();
    }
    return inetRO;
  }

  public ProxyAddressInet4FW inet4() {
    if (inet4RO == null) {
      inet4RO = new ProxyAddressInet4FW();
    }
    return inet4RO;
  }

  public ProxyAddressInet6FW inet6() {
    if (inet6RO == null) {
      inet6RO = new ProxyAddressInet6FW();
    }
    return inet6RO;
  }

  public ProxyAddressUnixFW unix() {
    if (unixRO == null) {
      unixRO = new ProxyAddressUnixFW();
    }
    return unixRO;
  }

  public ProxyAddressNoneFW none() {
    if (noneRO == null) {
      noneRO = new ProxyAddressNoneFW();
    }
    return noneRO;
  }

  @Override
  public ProxyAddressFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final ProxyAddressFamilyFW proxyAddressFamily = proxyAddressFamilyRO.tryWrap(buffer, offset, maxLimit);
    if (proxyAddressFamily == null) {
      return null;
    }
    switch (kind()) {
      case INET: {
        if (inet().tryWrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case INET4: {
        if (inet4().tryWrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case INET6: {
        if (inet6().tryWrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case UNIX: {
        if (unix().tryWrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case NONE: {
        if (none().tryWrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit) == null) {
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
  public ProxyAddressFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final ProxyAddressFamilyFW proxyAddressFamily = proxyAddressFamilyRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case INET: {
        inet().wrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit);
        break;
      }
      case INET4: {
        inet4().wrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit);
        break;
      }
      case INET6: {
        inet6().wrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit);
        break;
      }
      case UNIX: {
        unix().wrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit);
        break;
      }
      case NONE: {
        none().wrap(buffer, offset + proxyAddressFamily.sizeof(), maxLimit);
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
      case INET: {
        return inet().limit();
      }
      case INET4: {
        return inet4().limit();
      }
      case INET6: {
        return inet6().limit();
      }
      case UNIX: {
        return unix().limit();
      }
      case NONE: {
        return none().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case INET: {
        return String.format("PROXY_ADDRESS [inet=%s]", inet());
      }
      case INET4: {
        return String.format("PROXY_ADDRESS [inet4=%s]", inet4());
      }
      case INET6: {
        return String.format("PROXY_ADDRESS [inet6=%s]", inet6());
      }
      case UNIX: {
        return String.format("PROXY_ADDRESS [unix=%s]", unix());
      }
      case NONE: {
        return String.format("PROXY_ADDRESS [none=%s]", none());
      }
      default: {
        return String.format("PROXY_ADDRESS [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<ProxyAddressFW> {
    private final ProxyAddressFamilyFW.Builder proxyAddressFamilyRW = new ProxyAddressFamilyFW.Builder();

    private ProxyAddressInetFW.Builder inetRW;

    private ProxyAddressInet4FW.Builder inet4RW;

    private ProxyAddressInet6FW.Builder inet6RW;

    private ProxyAddressUnixFW.Builder unixRW;

    private ProxyAddressNoneFW.Builder noneRW;

    public Builder() {
      super(new ProxyAddressFW());
    }

    public Builder kind(ProxyAddressFamily value) {
      proxyAddressFamilyRW.wrap(buffer(), offset(), maxLimit());
      proxyAddressFamilyRW.set(value);
      limit(proxyAddressFamilyRW.build().limit());
      return this;
    }

    private ProxyAddressInetFW.Builder inet() {
      if (inetRW == null) {
        inetRW = new ProxyAddressInetFW.Builder();
      }
      return inetRW.wrap(buffer(), offset() + proxyAddressFamilyRW.sizeof(), maxLimit());
    }

    public Builder inet(Consumer<ProxyAddressInetFW.Builder> mutator) {
      kind(KIND_INET);
      ProxyAddressInetFW.Builder inet = inet();
      mutator.accept(inet);
      limit(inet.build().limit());
      return this;
    }

    public Builder inet(ProxyAddressInetFW field) {
      kind(KIND_INET);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ProxyAddressInet4FW.Builder inet4() {
      if (inet4RW == null) {
        inet4RW = new ProxyAddressInet4FW.Builder();
      }
      return inet4RW.wrap(buffer(), offset() + proxyAddressFamilyRW.sizeof(), maxLimit());
    }

    public Builder inet4(Consumer<ProxyAddressInet4FW.Builder> mutator) {
      kind(KIND_INET4);
      ProxyAddressInet4FW.Builder inet4 = inet4();
      mutator.accept(inet4);
      limit(inet4.build().limit());
      return this;
    }

    public Builder inet4(ProxyAddressInet4FW field) {
      kind(KIND_INET4);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ProxyAddressInet6FW.Builder inet6() {
      if (inet6RW == null) {
        inet6RW = new ProxyAddressInet6FW.Builder();
      }
      return inet6RW.wrap(buffer(), offset() + proxyAddressFamilyRW.sizeof(), maxLimit());
    }

    public Builder inet6(Consumer<ProxyAddressInet6FW.Builder> mutator) {
      kind(KIND_INET6);
      ProxyAddressInet6FW.Builder inet6 = inet6();
      mutator.accept(inet6);
      limit(inet6.build().limit());
      return this;
    }

    public Builder inet6(ProxyAddressInet6FW field) {
      kind(KIND_INET6);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ProxyAddressUnixFW.Builder unix() {
      if (unixRW == null) {
        unixRW = new ProxyAddressUnixFW.Builder();
      }
      return unixRW.wrap(buffer(), offset() + proxyAddressFamilyRW.sizeof(), maxLimit());
    }

    public Builder unix(Consumer<ProxyAddressUnixFW.Builder> mutator) {
      kind(KIND_UNIX);
      ProxyAddressUnixFW.Builder unix = unix();
      mutator.accept(unix);
      limit(unix.build().limit());
      return this;
    }

    public Builder unix(ProxyAddressUnixFW field) {
      kind(KIND_UNIX);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ProxyAddressNoneFW.Builder none() {
      if (noneRW == null) {
        noneRW = new ProxyAddressNoneFW.Builder();
      }
      return noneRW.wrap(buffer(), offset() + proxyAddressFamilyRW.sizeof(), maxLimit());
    }

    public Builder none(Consumer<ProxyAddressNoneFW.Builder> mutator) {
      kind(KIND_NONE);
      ProxyAddressNoneFW.Builder none = none();
      mutator.accept(none);
      limit(none.build().limit());
      return this;
    }

    public Builder none(ProxyAddressNoneFW field) {
      kind(KIND_NONE);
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
