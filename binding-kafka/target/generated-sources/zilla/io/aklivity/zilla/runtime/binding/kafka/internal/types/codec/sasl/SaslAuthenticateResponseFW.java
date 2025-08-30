// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.sasl;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SaslAuthenticateResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_ERROR_MESSAGE = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  public static final int FIELD_OFFSET_AUTH_BYTES_LEN = 0;

  private static final int FIELD_SIZE_AUTH_BYTES_LEN = 4;

  public static final int FIELD_OFFSET_AUTH_BYTES = FIELD_OFFSET_AUTH_BYTES_LEN + FIELD_SIZE_AUTH_BYTES_LEN;

  public static final int FIELD_OFFSET_SESSION_LIFETIME_MS = 0;

  private static final int FIELD_SIZE_SESSION_LIFETIME_MS = 8;

  private final String16FW errorMessageRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private OctetsFW authBytesRO = new OctetsFW();

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public String16FW errorMessage() {
    return errorMessageRO;
  }

  public int authBytesLen() {
    return buffer().getInt(errorMessageRO.limit() + FIELD_OFFSET_AUTH_BYTES_LEN, ByteOrder.BIG_ENDIAN);
  }

  public OctetsFW authBytes() {
    return authBytesLen() == -1 ? null : authBytesRO;
  }

  public long sessionLifetimeMs() {
    return buffer().getLong(authBytesRO.limit() + FIELD_OFFSET_SESSION_LIFETIME_MS, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public SaslAuthenticateResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    errorMessageRO.wrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit);
    authBytesRO.wrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_AUTH_BYTES, errorMessageRO.limit() + FIELD_OFFSET_AUTH_BYTES + ((int) authBytesLen() == -1 ? 0 : (int) authBytesLen()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SaslAuthenticateResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == errorMessageRO.tryWrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit)) {
      return null;
    }
    int limit;
    limit = errorMessageRO.limit() + FIELD_OFFSET_AUTH_BYTES + ((int) authBytesLen() == -1 ? 0 : (int) authBytesLen()) ;
    if (limit > maxLimit || null == authBytesRO.tryWrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_AUTH_BYTES, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return authBytesRO.limit() + FIELD_OFFSET_SESSION_LIFETIME_MS + FIELD_SIZE_SESSION_LIFETIME_MS;
  }

  @Override
  public String toString() {
    return String.format("SASL_AUTHENTICATE_RESPONSE [correlationId=%d, errorCode=%d, errorMessage=%s, authBytesLen=%d, authBytes=%s, sessionLifetimeMs=%d]", correlationId(), errorCode(), errorMessageRO.asString(), authBytesLen(), authBytes(), sessionLifetimeMs());
  }

  public static final class Builder extends Flyweight.Builder<SaslAuthenticateResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_ERROR_CODE = 1;

    private static final int INDEX_ERROR_MESSAGE = 2;

    public static final int DEFAULT_AUTH_BYTES_LEN = 0;

    private static final int INDEX_AUTH_BYTES = 3;

    private static final int INDEX_SESSION_LIFETIME_MS = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder errorMessageRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int dynamicOffsetAuthBytesLen;

    private final OctetsFW.Builder authBytesRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SaslAuthenticateResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder errorMessage() {
      assert lastFieldSet == INDEX_ERROR_MESSAGE - 1;
      return errorMessageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder errorMessage(String value) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    public Builder errorMessage(String16FW value) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(value);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    public Builder errorMessage(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder errorMessageRW = errorMessage();
      errorMessageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_ERROR_MESSAGE;
      limit(errorMessageRW.build().limit());
      return this;
    }

    private Builder authBytesLen(int value) {
      int newLimit = limit() + FIELD_SIZE_AUTH_BYTES_LEN;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      dynamicOffsetAuthBytesLen = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder authBytes() {
      authBytesLen(DEFAULT_AUTH_BYTES_LEN);
      assert lastFieldSet == INDEX_AUTH_BYTES - 1;
      return authBytesRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder authBytes(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder authBytesRW = authBytes();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        authBytesRW.set(value);
        newLimit = authBytesRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetAuthBytesLen);
      authBytesLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_AUTH_BYTES;
      return this;
    }

    public Builder authBytes(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder authBytesRW = authBytes();
      mutator.accept(authBytesRW);
      int newLimit = authBytesRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetAuthBytesLen);
      authBytesLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_AUTH_BYTES;
      return this;
    }

    public Builder authBytes(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder authBytesRW = authBytes();
      authBytesRW.set(buffer, offset, length);
      int newLimit = authBytesRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetAuthBytesLen);
      authBytesLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_AUTH_BYTES;
      return this;
    }

    public Builder sessionLifetimeMs(long value) {
      if (lastFieldSet < INDEX_AUTH_BYTES) {
        authBytes(b -> { });
        int limit = limit();
        limit(dynamicOffsetAuthBytesLen);
        authBytesLen(-1);
        limit(limit);
      }
      assert lastFieldSet == INDEX_SESSION_LIFETIME_MS - 1;
      int newLimit = limit() + FIELD_SIZE_SESSION_LIFETIME_MS;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_SESSION_LIFETIME_MS;
      limit(newLimit);
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetAuthBytesLen = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetAuthBytesLen = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(SaslAuthenticateResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SaslAuthenticateResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
