// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FindCoordinatorRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_KEY_TYPE = 0;

  private static final int FIELD_SIZE_KEY_TYPE = 1;

  private final String16FW keyRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW key() {
    return keyRO;
  }

  public byte keyType() {
    return buffer().getByte(keyRO.limit() + FIELD_OFFSET_KEY_TYPE);
  }

  @Override
  public FindCoordinatorRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    keyRO.wrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FindCoordinatorRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return keyRO.limit() + FIELD_OFFSET_KEY_TYPE + FIELD_SIZE_KEY_TYPE;
  }

  @Override
  public String toString() {
    return String.format("FIND_COORDINATOR_REQUEST [key=%s, keyType=%d]", keyRO.asString(), keyType());
  }

  public static final class Builder extends Flyweight.Builder<FindCoordinatorRequestFW> {
    private static final int INDEX_KEY = 0;

    private static final int INDEX_KEY_TYPE = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder keyRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new FindCoordinatorRequestFW());
    }

    private String16FW.Builder key() {
      assert lastFieldSet == INDEX_KEY - 1;
      return keyRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder key(String value) {
      String16FW.Builder keyRW = key();
      keyRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    public Builder key(String16FW value) {
      String16FW.Builder keyRW = key();
      keyRW.set(value);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    public Builder key(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder keyRW = key();
      keyRW.set(buffer, offset, length);
      lastFieldSet = INDEX_KEY;
      limit(keyRW.build().limit());
      return this;
    }

    public Builder keyType(byte value) {
      assert lastFieldSet == INDEX_KEY_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_KEY_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_KEY_TYPE;
      limit(newLimit);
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
    public Builder set(FindCoordinatorRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FindCoordinatorRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
