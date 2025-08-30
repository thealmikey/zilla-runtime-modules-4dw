// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.event;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class HttpRequestAcceptedExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_IDENTITY = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_SCHEME = 0;

  public static final int FIELD_OFFSET_METHOD = 0;

  public static final int FIELD_OFFSET_AUTHORITY = 0;

  public static final int FIELD_OFFSET_PATH = 0;

  private final String8FW identityRO = new String8FW();

  private final String8FW schemeRO = new String8FW();

  private final String8FW methodRO = new String8FW();

  private final String16FW authorityRO = new String16FW();

  private final String16FW pathRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String8FW identity() {
    return identityRO;
  }

  public String8FW scheme() {
    return schemeRO;
  }

  public String8FW method() {
    return methodRO;
  }

  public String16FW authority() {
    return authorityRO;
  }

  public String16FW path() {
    return pathRO;
  }

  @Override
  public HttpRequestAcceptedExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    identityRO.wrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit);
    schemeRO.wrap(buffer, identityRO.limit() + FIELD_OFFSET_SCHEME, maxLimit);
    methodRO.wrap(buffer, schemeRO.limit() + FIELD_OFFSET_METHOD, maxLimit);
    authorityRO.wrap(buffer, methodRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit);
    pathRO.wrap(buffer, authorityRO.limit() + FIELD_OFFSET_PATH, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public HttpRequestAcceptedExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == identityRO.tryWrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit)) {
      return null;
    }
    if (null == schemeRO.tryWrap(buffer, identityRO.limit() + FIELD_OFFSET_SCHEME, maxLimit)) {
      return null;
    }
    if (null == methodRO.tryWrap(buffer, schemeRO.limit() + FIELD_OFFSET_METHOD, maxLimit)) {
      return null;
    }
    if (null == authorityRO.tryWrap(buffer, methodRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit)) {
      return null;
    }
    if (null == pathRO.tryWrap(buffer, authorityRO.limit() + FIELD_OFFSET_PATH, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return pathRO.limit();
  }

  @Override
  public String toString() {
    return String.format("HTTP_REQUEST_ACCEPTED_EX [compositeId=%d, typeId=%d, identity=%s, scheme=%s, method=%s, authority=%s, path=%s]", compositeId(), typeId(), identityRO.asString(), schemeRO.asString(), methodRO.asString(), authorityRO.asString(), pathRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<HttpRequestAcceptedExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_IDENTITY = 2;

    private static final int INDEX_SCHEME = 3;

    private static final int INDEX_METHOD = 4;

    private static final int INDEX_AUTHORITY = 5;

    private static final int INDEX_PATH = 6;

    private static final int FIELD_COUNT = 7;

    private final String8FW.Builder identityRW = new String8FW.Builder();

    private final String8FW.Builder schemeRW = new String8FW.Builder();

    private final String8FW.Builder methodRW = new String8FW.Builder();

    private final String16FW.Builder authorityRW = new String16FW.Builder();

    private final String16FW.Builder pathRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new HttpRequestAcceptedExFW());
    }

    public Builder compositeId(long value) {
      assert lastFieldSet == INDEX_COMPOSITE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_COMPOSITE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_COMPOSITE_ID;
      limit(newLimit);
      return this;
    }

    public Builder typeId(int value) {
      if (lastFieldSet < INDEX_COMPOSITE_ID) {
        compositeId(DEFAULT_COMPOSITE_ID);
      }
      assert lastFieldSet == INDEX_TYPE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TYPE_ID;
      limit(newLimit);
      return this;
    }

    private String8FW.Builder identity() {
      assert lastFieldSet == INDEX_IDENTITY - 1;
      return identityRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder identity(String value) {
      String8FW.Builder identityRW = identity();
      identityRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    public Builder identity(String8FW value) {
      String8FW.Builder identityRW = identity();
      identityRW.set(value);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    public Builder identity(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder identityRW = identity();
      identityRW.set(buffer, offset, length);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    private String8FW.Builder scheme() {
      assert lastFieldSet == INDEX_SCHEME - 1;
      return schemeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder scheme(String value) {
      String8FW.Builder schemeRW = scheme();
      schemeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(String8FW value) {
      String8FW.Builder schemeRW = scheme();
      schemeRW.set(value);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder schemeRW = scheme();
      schemeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    private String8FW.Builder method() {
      assert lastFieldSet == INDEX_METHOD - 1;
      return methodRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder method(String value) {
      String8FW.Builder methodRW = method();
      methodRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    public Builder method(String8FW value) {
      String8FW.Builder methodRW = method();
      methodRW.set(value);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    public Builder method(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder methodRW = method();
      methodRW.set(buffer, offset, length);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    private String16FW.Builder authority() {
      assert lastFieldSet == INDEX_AUTHORITY - 1;
      return authorityRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder authority(String value) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    public Builder authority(String16FW value) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(value);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    public Builder authority(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(buffer, offset, length);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    private String16FW.Builder path() {
      assert lastFieldSet == INDEX_PATH - 1;
      return pathRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder path(String value) {
      String16FW.Builder pathRW = path();
      pathRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    public Builder path(String16FW value) {
      String16FW.Builder pathRW = path();
      pathRW.set(value);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    public Builder path(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder pathRW = path();
      pathRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(HttpRequestAcceptedExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public HttpRequestAcceptedExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
