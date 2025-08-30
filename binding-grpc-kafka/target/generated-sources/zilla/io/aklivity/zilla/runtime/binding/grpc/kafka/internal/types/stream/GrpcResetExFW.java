// TODO: license
package io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcResetExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_STATUS = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_MESSAGE = 0;

  private final String16FW statusRO = new String16FW();

  private String16FW messageRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW status() {
    return statusRO;
  }

  public String16FW message() {
    return messageRO;
  }

  @Override
  public GrpcResetExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    statusRO.wrap(buffer, offset + FIELD_OFFSET_STATUS, maxLimit);
    messageRO.wrap(buffer, statusRO.limit() + FIELD_OFFSET_MESSAGE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public GrpcResetExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == statusRO.tryWrap(buffer, offset + FIELD_OFFSET_STATUS, maxLimit)) {
      return null;
    }
    if (null == messageRO.tryWrap(buffer, statusRO.limit() + FIELD_OFFSET_MESSAGE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return messageRO.limit();
  }

  @Override
  public String toString() {
    return String.format("GRPC_RESET_EX [compositeId=%d, typeId=%d, status=%s, message=%s]", compositeId(), typeId(), statusRO.asString(), messageRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<GrpcResetExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_STATUS = 2;

    private static final int INDEX_MESSAGE = 3;

    public static final String DEFAULT_MESSAGE = null;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder statusRW = new String16FW.Builder();

    private final String16FW.Builder messageRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new GrpcResetExFW());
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

    private String16FW.Builder status() {
      assert lastFieldSet == INDEX_STATUS - 1;
      return statusRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder status(String value) {
      String16FW.Builder statusRW = status();
      statusRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_STATUS;
      limit(statusRW.build().limit());
      return this;
    }

    public Builder status(String16FW value) {
      String16FW.Builder statusRW = status();
      statusRW.set(value);
      lastFieldSet = INDEX_STATUS;
      limit(statusRW.build().limit());
      return this;
    }

    public Builder status(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder statusRW = status();
      statusRW.set(buffer, offset, length);
      lastFieldSet = INDEX_STATUS;
      limit(statusRW.build().limit());
      return this;
    }

    private String16FW.Builder message() {
      assert lastFieldSet == INDEX_MESSAGE - 1;
      return messageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder message(String value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(String16FW value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder messageRW = message();
      messageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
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
    public Builder set(GrpcResetExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public GrpcResetExFW build() {
      if (lastFieldSet < INDEX_MESSAGE) {
        message((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
