// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.sasl;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SaslHandshakeMechanismResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_MECHANISM = 0;

  private final String16FW mechanismRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW mechanism() {
    return mechanismRO;
  }

  @Override
  public SaslHandshakeMechanismResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    mechanismRO.wrap(buffer, offset + FIELD_OFFSET_MECHANISM, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SaslHandshakeMechanismResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == mechanismRO.tryWrap(buffer, offset + FIELD_OFFSET_MECHANISM, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return mechanismRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SASL_HANDSHAKE_MECHANISM_RESPONSE [mechanism=%s]", mechanismRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<SaslHandshakeMechanismResponseFW> {
    private static final int INDEX_MECHANISM = 0;

    private static final int FIELD_COUNT = 1;

    private final String16FW.Builder mechanismRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new SaslHandshakeMechanismResponseFW());
    }

    private String16FW.Builder mechanism() {
      assert lastFieldSet == INDEX_MECHANISM - 1;
      return mechanismRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder mechanism(String value) {
      String16FW.Builder mechanismRW = mechanism();
      mechanismRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MECHANISM;
      limit(mechanismRW.build().limit());
      return this;
    }

    public Builder mechanism(String16FW value) {
      String16FW.Builder mechanismRW = mechanism();
      mechanismRW.set(value);
      lastFieldSet = INDEX_MECHANISM;
      limit(mechanismRW.build().limit());
      return this;
    }

    public Builder mechanism(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder mechanismRW = mechanism();
      mechanismRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MECHANISM;
      limit(mechanismRW.build().limit());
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
    public Builder set(SaslHandshakeMechanismResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SaslHandshakeMechanismResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
