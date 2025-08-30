// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.HttpHeaderFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class HttpChallengeExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_HEADERS = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final Array32FW<HttpHeaderFW> headersRO = new Array32FW<HttpHeaderFW>(new HttpHeaderFW());

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public Array32FW<HttpHeaderFW> headers() {
    return headersRO;
  }

  @Override
  public HttpChallengeExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    headersRO.wrap(buffer, offset + FIELD_OFFSET_HEADERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public HttpChallengeExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == headersRO.tryWrap(buffer, offset + FIELD_OFFSET_HEADERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return headersRO.limit();
  }

  @Override
  public String toString() {
    return String.format("HTTP_CHALLENGE_EX [compositeId=%d, typeId=%d, headers=%s]", compositeId(), typeId(), headers());
  }

  public static final class Builder extends Flyweight.Builder<HttpChallengeExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_HEADERS = 2;

    private static final int FIELD_COUNT = 3;

    private final Array32FW.Builder<HttpHeaderFW.Builder, HttpHeaderFW> headersRW = new Array32FW.Builder<HttpHeaderFW.Builder, HttpHeaderFW>(new HttpHeaderFW.Builder(), new HttpHeaderFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new HttpChallengeExFW());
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

    public Builder headers(
        Consumer<Array32FW.Builder<HttpHeaderFW.Builder, HttpHeaderFW>> mutator) {
      assert lastFieldSet == INDEX_HEADERS - 1;
      Array32FW.Builder<HttpHeaderFW.Builder, HttpHeaderFW> headersRW = this.headersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(headersRW);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headers(Array32FW<HttpHeaderFW> field) {
      assert lastFieldSet == INDEX_HEADERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headersItem(Consumer<HttpHeaderFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_HEADERS - 1;
      if (lastFieldSet < INDEX_HEADERS) {
        headersRW.wrap(buffer(), limit(), maxLimit());
      }
      headersRW.item(mutator);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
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
    public Builder set(HttpChallengeExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public HttpChallengeExFW build() {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
