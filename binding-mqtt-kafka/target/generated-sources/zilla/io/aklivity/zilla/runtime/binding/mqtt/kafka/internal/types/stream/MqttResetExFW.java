// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttResetExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_SERVER_REF = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_REASON_CODE = 0;

  private static final int FIELD_SIZE_REASON_CODE = 1;

  public static final int FIELD_OFFSET_REASON = FIELD_OFFSET_REASON_CODE + FIELD_SIZE_REASON_CODE;

  private String16FW serverRefRO = new String16FW();

  private String16FW reasonRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW serverRef() {
    return serverRefRO;
  }

  public int reasonCode() {
    return (int)(buffer().getByte(serverRefRO.limit() + FIELD_OFFSET_REASON_CODE) & 0xFF);
  }

  public String16FW reason() {
    return reasonRO;
  }

  @Override
  public MqttResetExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    serverRefRO.wrap(buffer, offset + FIELD_OFFSET_SERVER_REF, maxLimit);
    reasonRO.wrap(buffer, serverRefRO.limit() + FIELD_OFFSET_REASON, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttResetExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == serverRefRO.tryWrap(buffer, offset + FIELD_OFFSET_SERVER_REF, maxLimit)) {
      return null;
    }
    if (null == reasonRO.tryWrap(buffer, serverRefRO.limit() + FIELD_OFFSET_REASON, maxLimit)) {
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
    return String.format("MQTT_RESET_EX [compositeId=%d, typeId=%d, serverRef=%s, reasonCode=%d, reason=%s]", compositeId(), typeId(), serverRefRO.asString(), reasonCode(), reasonRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttResetExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_SERVER_REF = 2;

    public static final String DEFAULT_SERVER_REF = null;

    private static final int INDEX_REASON_CODE = 3;

    public static final int DEFAULT_REASON_CODE = 0;

    private static final int INDEX_REASON = 4;

    public static final String DEFAULT_REASON = null;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder serverRefRW = new String16FW.Builder();

    private final String16FW.Builder reasonRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttResetExFW());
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

    private String16FW.Builder serverRef() {
      assert lastFieldSet == INDEX_SERVER_REF - 1;
      return serverRefRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder serverRef(String value) {
      String16FW.Builder serverRefRW = serverRef();
      serverRefRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SERVER_REF;
      limit(serverRefRW.build().limit());
      return this;
    }

    public Builder serverRef(String16FW value) {
      String16FW.Builder serverRefRW = serverRef();
      serverRefRW.set(value);
      lastFieldSet = INDEX_SERVER_REF;
      limit(serverRefRW.build().limit());
      return this;
    }

    public Builder serverRef(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder serverRefRW = serverRef();
      serverRefRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SERVER_REF;
      limit(serverRefRW.build().limit());
      return this;
    }

    public Builder reasonCode(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"reasonCode\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"reasonCode\"", value));
      }
      if (lastFieldSet < INDEX_SERVER_REF) {
        serverRef((String) null);
      }
      assert lastFieldSet == INDEX_REASON_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_REASON_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_REASON_CODE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder reason() {
      if (lastFieldSet < INDEX_REASON_CODE) {
        reasonCode(DEFAULT_REASON_CODE);
      }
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
    public Builder set(MqttResetExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttResetExFW build() {
      if (lastFieldSet < INDEX_REASON) {
        reason((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
