// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.codec;

import io.aklivity.zilla.runtime.binding.tls.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.tls.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsUnwrappedDataFW extends Flyweight {
  public static final int FIELD_OFFSET_INFO = 0;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 2;

  public static final int FIELD_OFFSET_PAYLOAD = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final TlsUnwrappedInfoFW infoRO = new TlsUnwrappedInfoFW();

  private final OctetsFW payloadRO = new OctetsFW();

  public TlsUnwrappedInfoFW info() {
    return infoRO;
  }

  public int length() {
    return (int)(buffer().getShort(infoRO.limit() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public OctetsFW payload() {
    return payloadRO;
  }

  @Override
  public TlsUnwrappedDataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    infoRO.wrap(buffer, offset + FIELD_OFFSET_INFO, maxLimit);
    payloadRO.wrap(buffer, infoRO.limit() + FIELD_OFFSET_PAYLOAD, infoRO.limit() + FIELD_OFFSET_PAYLOAD + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TlsUnwrappedDataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == infoRO.tryWrap(buffer, offset + FIELD_OFFSET_INFO, maxLimit)) {
      return null;
    }
    int limit;
    limit = infoRO.limit() + FIELD_OFFSET_PAYLOAD + (int) length();
    if (limit > maxLimit || null == payloadRO.tryWrap(buffer, infoRO.limit() + FIELD_OFFSET_PAYLOAD, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return payloadRO.limit();
  }

  @Override
  public String toString() {
    return String.format("TLS_UNWRAPPED_DATA [info=%s, length=%d, payload=%s]", info(), length(), payload());
  }

  public static final class Builder extends Flyweight.Builder<TlsUnwrappedDataFW> {
    private static final int INDEX_INFO = 0;

    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_PAYLOAD = 1;

    private static final int FIELD_COUNT = 2;

    private final TlsUnwrappedInfoFW.Builder infoRW = new TlsUnwrappedInfoFW.Builder();

    private int dynamicOffsetLength;

    private final OctetsFW.Builder payloadRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new TlsUnwrappedDataFW());
    }

    public Builder info(Consumer<TlsUnwrappedInfoFW.Builder> mutator) {
      assert lastFieldSet == INDEX_INFO - 1;
      TlsUnwrappedInfoFW.Builder infoRW = this.infoRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(infoRW);
      limit(infoRW.build().limit());
      lastFieldSet = INDEX_INFO;
      return this;
    }

    public Builder info(TlsUnwrappedInfoFW field) {
      assert lastFieldSet == INDEX_INFO - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_INFO;
      return this;
    }

    private Builder length(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"length\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"length\"", value));
      }
      if (lastFieldSet < INDEX_INFO) {
        info(b -> { });
      }
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder payload() {
      length(DEFAULT_LENGTH);
      assert lastFieldSet == INDEX_PAYLOAD - 1;
      return payloadRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder payload(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder payloadRW = payload();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"payload\" that does not default to null");
      }
      payloadRW.set(value);
      newLimit = payloadRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    public Builder payload(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder payloadRW = payload();
      mutator.accept(payloadRW);
      int newLimit = payloadRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    public Builder payload(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder payloadRW = payload();
      payloadRW.set(buffer, offset, length);
      int newLimit = payloadRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(TlsUnwrappedDataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TlsUnwrappedDataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
