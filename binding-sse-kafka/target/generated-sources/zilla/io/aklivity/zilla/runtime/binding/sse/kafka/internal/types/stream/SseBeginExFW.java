// TODO: license
package io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.sse.kafka.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SseBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_SCHEME = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_AUTHORITY = 0;

  public static final int FIELD_OFFSET_PATH = 0;

  public static final int FIELD_OFFSET_LAST_ID = 0;

  private final String16FW schemeRO = new String16FW();

  private final String16FW authorityRO = new String16FW();

  private final String16FW pathRO = new String16FW();

  private final String8FW lastIdRO = new String8FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW scheme() {
    return schemeRO;
  }

  public String16FW authority() {
    return authorityRO;
  }

  public String16FW path() {
    return pathRO;
  }

  public String8FW lastId() {
    return lastIdRO;
  }

  @Override
  public SseBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    schemeRO.wrap(buffer, offset + FIELD_OFFSET_SCHEME, maxLimit);
    authorityRO.wrap(buffer, schemeRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit);
    pathRO.wrap(buffer, authorityRO.limit() + FIELD_OFFSET_PATH, maxLimit);
    lastIdRO.wrap(buffer, pathRO.limit() + FIELD_OFFSET_LAST_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SseBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == schemeRO.tryWrap(buffer, offset + FIELD_OFFSET_SCHEME, maxLimit)) {
      return null;
    }
    if (null == authorityRO.tryWrap(buffer, schemeRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit)) {
      return null;
    }
    if (null == pathRO.tryWrap(buffer, authorityRO.limit() + FIELD_OFFSET_PATH, maxLimit)) {
      return null;
    }
    if (null == lastIdRO.tryWrap(buffer, pathRO.limit() + FIELD_OFFSET_LAST_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return lastIdRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SSE_BEGIN_EX [compositeId=%d, typeId=%d, scheme=%s, authority=%s, path=%s, lastId=%s]", compositeId(), typeId(), schemeRO.asString(), authorityRO.asString(), pathRO.asString(), lastIdRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<SseBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_SCHEME = 2;

    private static final int INDEX_AUTHORITY = 3;

    private static final int INDEX_PATH = 4;

    private static final int INDEX_LAST_ID = 5;

    private static final int FIELD_COUNT = 6;

    private final String16FW.Builder schemeRW = new String16FW.Builder();

    private final String16FW.Builder authorityRW = new String16FW.Builder();

    private final String16FW.Builder pathRW = new String16FW.Builder();

    private final String8FW.Builder lastIdRW = new String8FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SseBeginExFW());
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

    private String16FW.Builder scheme() {
      assert lastFieldSet == INDEX_SCHEME - 1;
      return schemeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder scheme(String value) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(String16FW value) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(value);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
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

    private String8FW.Builder lastId() {
      assert lastFieldSet == INDEX_LAST_ID - 1;
      return lastIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder lastId(String value) {
      String8FW.Builder lastIdRW = lastId();
      lastIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_LAST_ID;
      limit(lastIdRW.build().limit());
      return this;
    }

    public Builder lastId(String8FW value) {
      String8FW.Builder lastIdRW = lastId();
      lastIdRW.set(value);
      lastFieldSet = INDEX_LAST_ID;
      limit(lastIdRW.build().limit());
      return this;
    }

    public Builder lastId(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder lastIdRW = lastId();
      lastIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_LAST_ID;
      limit(lastIdRW.build().limit());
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
    public Builder set(SseBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SseBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
