// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FindCoordinatorResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_ERROR_MESSAGE = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  public static final int FIELD_OFFSET_NODE_ID = 0;

  private static final int FIELD_SIZE_NODE_ID = 4;

  public static final int FIELD_OFFSET_HOST = FIELD_OFFSET_NODE_ID + FIELD_SIZE_NODE_ID;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  private String16FW errorMessageRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW hostRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public String16FW errorMessage() {
    return errorMessageRO;
  }

  public int nodeId() {
    return buffer().getInt(errorMessageRO.limit() + FIELD_OFFSET_NODE_ID, ByteOrder.BIG_ENDIAN);
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public FindCoordinatorResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    errorMessageRO.wrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit);
    hostRO.wrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_HOST, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FindCoordinatorResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == errorMessageRO.tryWrap(buffer, offset + FIELD_OFFSET_ERROR_MESSAGE, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, errorMessageRO.limit() + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return hostRO.limit() + FIELD_OFFSET_PORT + FIELD_SIZE_PORT;
  }

  @Override
  public String toString() {
    return String.format("FIND_COORDINATOR_RESPONSE [correlationId=%d, throttleTimeMillis=%d, errorCode=%d, errorMessage=%s, nodeId=%d, host=%s, port=%d]", correlationId(), throttleTimeMillis(), errorCode(), errorMessageRO.asString(), nodeId(), hostRO.asString(), port());
  }

  public static final class Builder extends Flyweight.Builder<FindCoordinatorResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_THROTTLE_TIME_MILLIS = 1;

    private static final int INDEX_ERROR_CODE = 2;

    private static final int INDEX_ERROR_MESSAGE = 3;

    public static final String DEFAULT_ERROR_MESSAGE = null;

    private static final int INDEX_NODE_ID = 4;

    private static final int INDEX_HOST = 5;

    private static final int INDEX_PORT = 6;

    private static final int FIELD_COUNT = 7;

    private final String16FW.Builder errorMessageRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder hostRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new FindCoordinatorResponseFW());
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

    public Builder throttleTimeMillis(int value) {
      assert lastFieldSet == INDEX_THROTTLE_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE_TIME_MILLIS;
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

    public Builder nodeId(int value) {
      if (lastFieldSet < INDEX_ERROR_MESSAGE) {
        errorMessage((String) null);
      }
      assert lastFieldSet == INDEX_NODE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_NODE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_NODE_ID;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder host() {
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(String16FW value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PORT;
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
    public Builder set(FindCoordinatorResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FindCoordinatorResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
