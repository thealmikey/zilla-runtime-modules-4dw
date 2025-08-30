// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.sasl;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SaslAuthenticateRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_AUTH_BYTES_LEN = 0;

  private static final int FIELD_SIZE_AUTH_BYTES_LEN = 4;

  public static final int FIELD_OFFSET_AUTH_BYTES = FIELD_OFFSET_AUTH_BYTES_LEN + FIELD_SIZE_AUTH_BYTES_LEN;

  private OctetsFW authBytesRO = new OctetsFW();

  public int authBytesLen() {
    return buffer().getInt(offset() + FIELD_OFFSET_AUTH_BYTES_LEN, ByteOrder.BIG_ENDIAN);
  }

  public OctetsFW authBytes() {
    return authBytesLen() == -1 ? null : authBytesRO;
  }

  @Override
  public SaslAuthenticateRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    authBytesRO.wrap(buffer, offset + FIELD_OFFSET_AUTH_BYTES, offset + FIELD_OFFSET_AUTH_BYTES + ((int) authBytesLen() == -1 ? 0 : (int) authBytesLen()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SaslAuthenticateRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_AUTH_BYTES + ((int) authBytesLen() == -1 ? 0 : (int) authBytesLen());
    if (limit > maxLimit || null == authBytesRO.tryWrap(buffer, offset + FIELD_OFFSET_AUTH_BYTES, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return authBytesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SASL_AUTHENTICATE_REQUEST [authBytesLen=%d, authBytes=%s]", authBytesLen(), authBytes());
  }

  public static final class Builder extends Flyweight.Builder<SaslAuthenticateRequestFW> {
    public static final int DEFAULT_AUTH_BYTES_LEN = 0;

    private static final int INDEX_AUTH_BYTES = 0;

    private static final int FIELD_COUNT = 1;

    private int dynamicOffsetAuthBytesLen;

    private final OctetsFW.Builder authBytesRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SaslAuthenticateRequestFW());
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
    public Builder set(SaslAuthenticateRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SaslAuthenticateRequestFW build() {
      if (lastFieldSet < INDEX_AUTH_BYTES) {
        authBytes(b -> { });
        int limit = limit();
        limit(dynamicOffsetAuthBytesLen);
        authBytesLen(-1);
        limit(limit);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
