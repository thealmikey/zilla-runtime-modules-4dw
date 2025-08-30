// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxySecureInfoFW extends Flyweight {
  public static final ProxySecureInfoType KIND_VERSION = ProxySecureInfoType.VERSION;

  public static final ProxySecureInfoType KIND_NAME = ProxySecureInfoType.NAME;

  public static final ProxySecureInfoType KIND_CIPHER = ProxySecureInfoType.CIPHER;

  public static final ProxySecureInfoType KIND_SIGNATURE = ProxySecureInfoType.SIGNATURE;

  public static final ProxySecureInfoType KIND_KEY = ProxySecureInfoType.KEY;

  private final ProxySecureInfoTypeFW proxySecureInfoTypeRO = new ProxySecureInfoTypeFW();

  private String8FW versionRO;

  private String16FW nameRO;

  private String8FW cipherRO;

  private String8FW signatureRO;

  private String8FW keyRO;

  public ProxySecureInfoType kind() {
    return proxySecureInfoTypeRO.get();
  }

  public String8FW version() {
    if (versionRO == null) {
      versionRO = new String8FW();
    }
    return versionRO;
  }

  public String16FW name() {
    if (nameRO == null) {
      nameRO = new String16FW();
    }
    return nameRO;
  }

  public String8FW cipher() {
    if (cipherRO == null) {
      cipherRO = new String8FW();
    }
    return cipherRO;
  }

  public String8FW signature() {
    if (signatureRO == null) {
      signatureRO = new String8FW();
    }
    return signatureRO;
  }

  public String8FW key() {
    if (keyRO == null) {
      keyRO = new String8FW();
    }
    return keyRO;
  }

  @Override
  public ProxySecureInfoFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final ProxySecureInfoTypeFW proxySecureInfoType = proxySecureInfoTypeRO.tryWrap(buffer, offset, maxLimit);
    if (proxySecureInfoType == null) {
      return null;
    }
    switch (kind()) {
      case VERSION: {
        if (version().tryWrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case NAME: {
        if (name().tryWrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case CIPHER: {
        if (cipher().tryWrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case SIGNATURE: {
        if (signature().tryWrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case KEY: {
        if (key().tryWrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit) == null) {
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
  public ProxySecureInfoFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final ProxySecureInfoTypeFW proxySecureInfoType = proxySecureInfoTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case VERSION: {
        version().wrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit);
        break;
      }
      case NAME: {
        name().wrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit);
        break;
      }
      case CIPHER: {
        cipher().wrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit);
        break;
      }
      case SIGNATURE: {
        signature().wrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit);
        break;
      }
      case KEY: {
        key().wrap(buffer, offset + proxySecureInfoType.sizeof(), maxLimit);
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
      case VERSION: {
        return version().limit();
      }
      case NAME: {
        return name().limit();
      }
      case CIPHER: {
        return cipher().limit();
      }
      case SIGNATURE: {
        return signature().limit();
      }
      case KEY: {
        return key().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case VERSION: {
        return String.format("PROXY_SECURE_INFO [version=%s]", version());
      }
      case NAME: {
        return String.format("PROXY_SECURE_INFO [name=%s]", name().asString());
      }
      case CIPHER: {
        return String.format("PROXY_SECURE_INFO [cipher=%s]", cipher());
      }
      case SIGNATURE: {
        return String.format("PROXY_SECURE_INFO [signature=%s]", signature());
      }
      case KEY: {
        return String.format("PROXY_SECURE_INFO [key=%s]", key());
      }
      default: {
        return String.format("PROXY_SECURE_INFO [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<ProxySecureInfoFW> {
    private final ProxySecureInfoTypeFW.Builder proxySecureInfoTypeRW = new ProxySecureInfoTypeFW.Builder();

    private String8FW.Builder versionRW;

    private String16FW.Builder nameRW;

    private String8FW.Builder cipherRW;

    private String8FW.Builder signatureRW;

    private String8FW.Builder keyRW;

    public Builder() {
      super(new ProxySecureInfoFW());
    }

    public Builder kind(ProxySecureInfoType value) {
      proxySecureInfoTypeRW.wrap(buffer(), offset(), maxLimit());
      proxySecureInfoTypeRW.set(value);
      limit(proxySecureInfoTypeRW.build().limit());
      return this;
    }

    private String8FW.Builder version() {
      if (versionRW == null) {
        versionRW = new String8FW.Builder();
      }
      return versionRW.wrap(buffer(), offset() + proxySecureInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder version(String value) {
      kind(KIND_VERSION);
      String8FW.Builder version = version();
      version.set(value, StandardCharsets.UTF_8);
      limit(version.build().limit());
      return this;
    }

    public Builder version(StringFW value) {
      kind(KIND_VERSION);
      String8FW.Builder version = version();
      version.set(value);
      limit(version.build().limit());
      return this;
    }

    private String16FW.Builder name() {
      if (nameRW == null) {
        nameRW = new String16FW.Builder();
      }
      return nameRW.wrap(buffer(), offset() + proxySecureInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder name(String value) {
      kind(KIND_NAME);
      String16FW.Builder name = name();
      name.set(value, StandardCharsets.UTF_8);
      limit(name.build().limit());
      return this;
    }

    public Builder name(StringFW value) {
      kind(KIND_NAME);
      String16FW.Builder name = name();
      name.set(value);
      limit(name.build().limit());
      return this;
    }

    private String8FW.Builder cipher() {
      if (cipherRW == null) {
        cipherRW = new String8FW.Builder();
      }
      return cipherRW.wrap(buffer(), offset() + proxySecureInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder cipher(String value) {
      kind(KIND_CIPHER);
      String8FW.Builder cipher = cipher();
      cipher.set(value, StandardCharsets.UTF_8);
      limit(cipher.build().limit());
      return this;
    }

    public Builder cipher(StringFW value) {
      kind(KIND_CIPHER);
      String8FW.Builder cipher = cipher();
      cipher.set(value);
      limit(cipher.build().limit());
      return this;
    }

    private String8FW.Builder signature() {
      if (signatureRW == null) {
        signatureRW = new String8FW.Builder();
      }
      return signatureRW.wrap(buffer(), offset() + proxySecureInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder signature(String value) {
      kind(KIND_SIGNATURE);
      String8FW.Builder signature = signature();
      signature.set(value, StandardCharsets.UTF_8);
      limit(signature.build().limit());
      return this;
    }

    public Builder signature(StringFW value) {
      kind(KIND_SIGNATURE);
      String8FW.Builder signature = signature();
      signature.set(value);
      limit(signature.build().limit());
      return this;
    }

    private String8FW.Builder key() {
      if (keyRW == null) {
        keyRW = new String8FW.Builder();
      }
      return keyRW.wrap(buffer(), offset() + proxySecureInfoTypeRW.sizeof(), maxLimit());
    }

    public Builder key(String value) {
      kind(KIND_KEY);
      String8FW.Builder key = key();
      key.set(value, StandardCharsets.UTF_8);
      limit(key.build().limit());
      return this;
    }

    public Builder key(StringFW value) {
      kind(KIND_KEY);
      String8FW.Builder key = key();
      key.set(value);
      limit(key.build().limit());
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
