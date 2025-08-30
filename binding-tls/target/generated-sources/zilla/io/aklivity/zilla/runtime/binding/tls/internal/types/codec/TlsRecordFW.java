// TODO: license
package io.aklivity.zilla.runtime.binding.tls.internal.types.codec;

import io.aklivity.zilla.runtime.binding.tls.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.tls.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.tls.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TlsRecordFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  private static final int FIELD_SIZE_TYPE = 1;

  public static final int FIELD_OFFSET_VERSION = FIELD_OFFSET_TYPE + FIELD_SIZE_TYPE;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 2;

  public static final int FIELD_OFFSET_PAYLOAD = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final TlsProtocolVersionFW versionRO = new TlsProtocolVersionFW();

  private final OctetsFW payloadRO = new OctetsFW();

  public int type() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE) & 0xFF);
  }

  public TlsProtocolVersionFW version() {
    return versionRO;
  }

  public int length() {
    return (int)(buffer().getShort(versionRO.limit() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public OctetsFW payload() {
    return payloadRO;
  }

  @Override
  public TlsRecordFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    versionRO.wrap(buffer, offset + FIELD_OFFSET_VERSION, maxLimit);
    payloadRO.wrap(buffer, versionRO.limit() + FIELD_OFFSET_PAYLOAD, versionRO.limit() + FIELD_OFFSET_PAYLOAD + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TlsRecordFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == versionRO.tryWrap(buffer, offset + FIELD_OFFSET_VERSION, maxLimit)) {
      return null;
    }
    int limit;
    limit = versionRO.limit() + FIELD_OFFSET_PAYLOAD + (int) length();
    if (limit > maxLimit || null == payloadRO.tryWrap(buffer, versionRO.limit() + FIELD_OFFSET_PAYLOAD, limit)) {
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
    return String.format("TLS_RECORD [type=%d, version=%s, length=%d, payload=%s]", type(), version(), length(), payload());
  }

  public static final class Builder extends Flyweight.Builder<TlsRecordFW> {
    private static final int INDEX_TYPE = 0;

    private static final int INDEX_VERSION = 1;

    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_PAYLOAD = 2;

    private static final int FIELD_COUNT = 3;

    private final TlsProtocolVersionFW.Builder versionRW = new TlsProtocolVersionFW.Builder();

    private int dynamicOffsetLength;

    private final OctetsFW.Builder payloadRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new TlsRecordFW());
    }

    public Builder type(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"type\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"type\"", value));
      }
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_TYPE;
      limit(newLimit);
      return this;
    }

    public Builder version(Consumer<TlsProtocolVersionFW.Builder> mutator) {
      assert lastFieldSet == INDEX_VERSION - 1;
      TlsProtocolVersionFW.Builder versionRW = this.versionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(versionRW);
      limit(versionRW.build().limit());
      lastFieldSet = INDEX_VERSION;
      return this;
    }

    public Builder version(TlsProtocolVersionFW field) {
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VERSION;
      return this;
    }

    private Builder length(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"length\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"length\"", value));
      }
      if (lastFieldSet < INDEX_VERSION) {
        version(b -> { });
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
    public Builder set(TlsRecordFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TlsRecordFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
