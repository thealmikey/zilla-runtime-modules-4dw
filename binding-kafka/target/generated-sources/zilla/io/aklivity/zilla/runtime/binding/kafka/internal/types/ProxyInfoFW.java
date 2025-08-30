// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyInfoFW extends Flyweight {
  public static final ProxyInfoType KIND_ALPN = ProxyInfoType.ALPN;

  public static final ProxyInfoType KIND_AUTHORITY = ProxyInfoType.AUTHORITY;

  public static final ProxyInfoType KIND_IDENTITY = ProxyInfoType.IDENTITY;

  public static final ProxyInfoType KIND_NAMESPACE = ProxyInfoType.NAMESPACE;

  public static final ProxyInfoType KIND_SECURE = ProxyInfoType.SECURE;

  private final ProxyInfoTypeFW proxyInfoTypeRO = new ProxyInfoTypeFW();

  private String8FW alpnRO;

  private String16FW authorityRO;

  private ProxyIdentityFW identityRO;

  private String16FW namespaceRO;

  private ProxySecureInfoFW secureRO;

  public ProxyInfoType kind() {
    return proxyInfoTypeRO.get();
  }

  public String8FW alpn() {
    if (alpnRO == null) {
      alpnRO = new String8FW();
    }
    return alpnRO;
  }

  public String16FW authority() {
    if (authorityRO == null) {
      authorityRO = new String16FW();
    }
    return authorityRO;
  }

  public ProxyIdentityFW identity() {
    if (identityRO == null) {
      identityRO = new ProxyIdentityFW();
    }
    return identityRO;
  }

  public String16FW namespace() {
    if (namespaceRO == null) {
      namespaceRO = new String16FW();
    }
    return namespaceRO;
  }

  public ProxySecureInfoFW secure() {
    if (secureRO == null) {
      secureRO = new ProxySecureInfoFW();
    }
    return secureRO;
  }

  @Override
  public ProxyInfoFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final ProxyInfoTypeFW proxyInfoType = proxyInfoTypeRO.tryWrap(buffer, offset, maxLimit);
    if (proxyInfoType == null) {
      return null;
    }
    switch (kind()) {
      case ALPN: {
        if (alpn().tryWrap(buffer, offset + proxyInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case AUTHORITY: {
        if (authority().tryWrap(buffer, offset + proxyInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case IDENTITY: {
        if (identity().tryWrap(buffer, offset + proxyInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case NAMESPACE: {
        if (namespace().tryWrap(buffer, offset + proxyInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case SECURE: {
        if (secure().tryWrap(buffer, offset + proxyInfoType.sizeof(), maxLimit) == null) {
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
  public ProxyInfoFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final ProxyInfoTypeFW proxyInfoType = proxyInfoTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case ALPN: {
        alpn().wrap(buffer, offset + proxyInfoType.sizeof(), maxLimit);
        break;
      }
      case AUTHORITY: {
        authority().wrap(buffer, offset + proxyInfoType.sizeof(), maxLimit);
        break;
      }
      case IDENTITY: {
        identity().wrap(buffer, offset + proxyInfoType.sizeof(), maxLimit);
        break;
      }
      case NAMESPACE: {
        namespace().wrap(buffer, offset + proxyInfoType.sizeof(), maxLimit);
        break;
      }
      case SECURE: {
        secure().wrap(buffer, offset + proxyInfoType.sizeof(), maxLimit);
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
      case ALPN: {
        return alpn().limit();
      }
      case AUTHORITY: {
        return authority().limit();
      }
      case IDENTITY: {
        return identity().limit();
      }
      case NAMESPACE: {
        return namespace().limit();
      }
      case SECURE: {
        return secure().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case ALPN: {
        return String.format("PROXY_INFO [alpn=%s]", alpn());
      }
      case AUTHORITY: {
        return String.format("PROXY_INFO [authority=%s]", authority().asString());
      }
      case IDENTITY: {
        return String.format("PROXY_INFO [identity=%s]", identity());
      }
      case NAMESPACE: {
        return String.format("PROXY_INFO [namespace=%s]", namespace().asString());
      }
      case SECURE: {
        return String.format("PROXY_INFO [secure=%s]", secure());
      }
      default: {
        return String.format("PROXY_INFO [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<ProxyInfoFW> {
    private final ProxyInfoTypeFW.Builder proxyInfoTypeRW = new ProxyInfoTypeFW.Builder();

    private String8FW.Builder alpnRW;

    private String16FW.Builder authorityRW;

    private ProxyIdentityFW.Builder identityRW;

    private String16FW.Builder namespaceRW;

    private ProxySecureInfoFW.Builder secureRW;

    public Builder() {
      super(new ProxyInfoFW());
    }

    public Builder kind(ProxyInfoType value) {
      proxyInfoTypeRW.wrap(buffer(), offset(), maxLimit());
      proxyInfoTypeRW.set(value);
      limit(proxyInfoTypeRW.build().limit());
      return this;
    }

    private String8FW.Builder alpn() {
      if (alpnRW == null) {
        alpnRW = new String8FW.Builder();
      }
      return alpnRW.wrap(buffer(), offset() + proxyInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder alpn(String value) {
      kind(KIND_ALPN);
      String8FW.Builder alpn = alpn();
      alpn.set(value, StandardCharsets.UTF_8);
      limit(alpn.build().limit());
      return this;
    }

    public Builder alpn(StringFW value) {
      kind(KIND_ALPN);
      String8FW.Builder alpn = alpn();
      alpn.set(value);
      limit(alpn.build().limit());
      return this;
    }

    private String16FW.Builder authority() {
      if (authorityRW == null) {
        authorityRW = new String16FW.Builder();
      }
      return authorityRW.wrap(buffer(), offset() + proxyInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder authority(String value) {
      kind(KIND_AUTHORITY);
      String16FW.Builder authority = authority();
      authority.set(value, StandardCharsets.UTF_8);
      limit(authority.build().limit());
      return this;
    }

    public Builder authority(StringFW value) {
      kind(KIND_AUTHORITY);
      String16FW.Builder authority = authority();
      authority.set(value);
      limit(authority.build().limit());
      return this;
    }

    private ProxyIdentityFW.Builder identity() {
      if (identityRW == null) {
        identityRW = new ProxyIdentityFW.Builder();
      }
      return identityRW.wrap(buffer(), offset() + proxyInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder identity(Consumer<ProxyIdentityFW.Builder> mutator) {
      kind(KIND_IDENTITY);
      ProxyIdentityFW.Builder identity = identity();
      mutator.accept(identity);
      limit(identity.build().limit());
      return this;
    }

    public Builder identity(ProxyIdentityFW field) {
      kind(KIND_IDENTITY);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private String16FW.Builder namespace() {
      if (namespaceRW == null) {
        namespaceRW = new String16FW.Builder();
      }
      return namespaceRW.wrap(buffer(), offset() + proxyInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder namespace(String value) {
      kind(KIND_NAMESPACE);
      String16FW.Builder namespace = namespace();
      namespace.set(value, StandardCharsets.UTF_8);
      limit(namespace.build().limit());
      return this;
    }

    public Builder namespace(StringFW value) {
      kind(KIND_NAMESPACE);
      String16FW.Builder namespace = namespace();
      namespace.set(value);
      limit(namespace.build().limit());
      return this;
    }

    private ProxySecureInfoFW.Builder secure() {
      if (secureRW == null) {
        secureRW = new ProxySecureInfoFW.Builder();
      }
      return secureRW.wrap(buffer(), offset() + proxyInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder secure(Consumer<ProxySecureInfoFW.Builder> mutator) {
      kind(KIND_SECURE);
      ProxySecureInfoFW.Builder secure = secure();
      mutator.accept(secure);
      limit(secure.build().limit());
      return this;
    }

    public Builder secure(ProxySecureInfoFW field) {
      kind(KIND_SECURE);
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
