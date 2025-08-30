// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class RequestHeaderFW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 4;

  public static final int FIELD_OFFSET_API_KEY = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private static final int FIELD_SIZE_API_KEY = 2;

  public static final int FIELD_OFFSET_API_VERSION = FIELD_OFFSET_API_KEY + FIELD_SIZE_API_KEY;

  private static final int FIELD_SIZE_API_VERSION = 2;

  public static final int FIELD_OFFSET_CORRELATION_ID = FIELD_OFFSET_API_VERSION + FIELD_SIZE_API_VERSION;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_CLIENT_ID = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private final String16FW clientIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int length() {
    return buffer().getInt(offset() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN);
  }

  public short apiKey() {
    return buffer().getShort(offset() + FIELD_OFFSET_API_KEY, ByteOrder.BIG_ENDIAN);
  }

  public short apiVersion() {
    return buffer().getShort(offset() + FIELD_OFFSET_API_VERSION, ByteOrder.BIG_ENDIAN);
  }

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public String16FW clientId() {
    return clientIdRO;
  }

  @Override
  public RequestHeaderFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    clientIdRO.wrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public RequestHeaderFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return clientIdRO.limit();
  }

  @Override
  public String toString() {
    return String.format("REQUEST_HEADER [length=%d, apiKey=%d, apiVersion=%d, correlationId=%d, clientId=%s]", length(), apiKey(), apiVersion(), correlationId(), clientIdRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<RequestHeaderFW> {
    private static final int INDEX_LENGTH = 0;

    private static final int INDEX_API_KEY = 1;

    private static final int INDEX_API_VERSION = 2;

    private static final int INDEX_CORRELATION_ID = 3;

    private static final int INDEX_CLIENT_ID = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder clientIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new RequestHeaderFW());
    }

    public Builder length(int value) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_LENGTH;
      limit(newLimit);
      return this;
    }

    public Builder apiKey(short value) {
      assert lastFieldSet == INDEX_API_KEY - 1;
      int newLimit = limit() + FIELD_SIZE_API_KEY;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_API_KEY;
      limit(newLimit);
      return this;
    }

    public Builder apiVersion(short value) {
      assert lastFieldSet == INDEX_API_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_API_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_API_VERSION;
      limit(newLimit);
      return this;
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

    private String16FW.Builder clientId() {
      assert lastFieldSet == INDEX_CLIENT_ID - 1;
      return clientIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clientId(String value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(String16FW value) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(value);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder clientIdRW = clientId();
      clientIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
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
    public Builder set(RequestHeaderFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public RequestHeaderFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
