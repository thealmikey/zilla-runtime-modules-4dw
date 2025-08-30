// TODO: license
package io.aklivity.zilla.runtime.guard.jwt.internal.types.event;

import io.aklivity.zilla.runtime.guard.jwt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.guard.jwt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.guard.jwt.internal.types.String16FW;
import io.aklivity.zilla.runtime.guard.jwt.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class JwtAuthorizationFailedExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_IDENTITY = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_REASON = 0;

  private final String8FW identityRO = new String8FW();

  private final String16FW reasonRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String8FW identity() {
    return identityRO;
  }

  public String16FW reason() {
    return reasonRO;
  }

  @Override
  public JwtAuthorizationFailedExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    identityRO.wrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit);
    reasonRO.wrap(buffer, identityRO.limit() + FIELD_OFFSET_REASON, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public JwtAuthorizationFailedExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == identityRO.tryWrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit)) {
      return null;
    }
    if (null == reasonRO.tryWrap(buffer, identityRO.limit() + FIELD_OFFSET_REASON, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return reasonRO.limit();
  }

  @Override
  public String toString() {
    return String.format("JWT_AUTHORIZATION_FAILED_EX [compositeId=%d, typeId=%d, identity=%s, reason=%s]", compositeId(), typeId(), identityRO.asString(), reasonRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<JwtAuthorizationFailedExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_IDENTITY = 2;

    private static final int INDEX_REASON = 3;

    private static final int FIELD_COUNT = 4;

    private final String8FW.Builder identityRW = new String8FW.Builder();

    private final String16FW.Builder reasonRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new JwtAuthorizationFailedExFW());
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

    private String16FW.Builder reason() {
      assert lastFieldSet == INDEX_REASON - 1;
      return reasonRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder reason(String value) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
      return this;
    }

    public Builder reason(String16FW value) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(value);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
      return this;
    }

    public Builder reason(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder reasonRW = reason();
      reasonRW.set(buffer, offset, length);
      lastFieldSet = INDEX_REASON;
      limit(reasonRW.build().limit());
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
    public Builder set(JwtAuthorizationFailedExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public JwtAuthorizationFailedExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
