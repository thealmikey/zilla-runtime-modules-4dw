// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttExpirySignalFW extends Flyweight {
  public static final int FIELD_OFFSET_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  public static final int FIELD_OFFSET_DELAY = 0;

  private static final int FIELD_SIZE_DELAY = 4;

  public static final int FIELD_OFFSET_EXPIRE_AT = FIELD_OFFSET_DELAY + FIELD_SIZE_DELAY;

  private static final int FIELD_SIZE_EXPIRE_AT = 8;

  private final String16FW instanceIdRO = new String16FW();

  private final String16FW clientIdRO = new String16FW();

  public String16FW instanceId() {
    return instanceIdRO;
  }

  public String16FW clientId() {
    return clientIdRO;
  }

  public int delay() {
    return buffer().getInt(clientIdRO.limit() + FIELD_OFFSET_DELAY);
  }

  public long expireAt() {
    return buffer().getLong(clientIdRO.limit() + FIELD_OFFSET_EXPIRE_AT);
  }

  @Override
  public MqttExpirySignalFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    instanceIdRO.wrap(buffer, offset + FIELD_OFFSET_INSTANCE_ID, maxLimit);
    clientIdRO.wrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttExpirySignalFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == instanceIdRO.tryWrap(buffer, offset + FIELD_OFFSET_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return clientIdRO.limit() + FIELD_OFFSET_EXPIRE_AT + FIELD_SIZE_EXPIRE_AT;
  }

  @Override
  public String toString() {
    return String.format("MQTT_EXPIRY_SIGNAL [instanceId=%s, clientId=%s, delay=%d, expireAt=%d]", instanceIdRO.asString(), clientIdRO.asString(), delay(), expireAt());
  }

  public static final class Builder extends Flyweight.Builder<MqttExpirySignalFW> {
    private static final int INDEX_INSTANCE_ID = 0;

    private static final int INDEX_CLIENT_ID = 1;

    private static final int INDEX_DELAY = 2;

    public static final int DEFAULT_DELAY = 0;

    private static final int INDEX_EXPIRE_AT = 3;

    public static final long DEFAULT_EXPIRE_AT = -1;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder instanceIdRW = new String16FW.Builder();

    private final String16FW.Builder clientIdRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttExpirySignalFW());
    }

    private String16FW.Builder instanceId() {
      assert lastFieldSet == INDEX_INSTANCE_ID - 1;
      return instanceIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder instanceId(String value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(String16FW value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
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

    public Builder delay(int value) {
      assert lastFieldSet == INDEX_DELAY - 1;
      int newLimit = limit() + FIELD_SIZE_DELAY;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DELAY;
      limit(newLimit);
      return this;
    }

    public Builder expireAt(long value) {
      if (lastFieldSet < INDEX_DELAY) {
        delay(DEFAULT_DELAY);
      }
      assert lastFieldSet == INDEX_EXPIRE_AT - 1;
      int newLimit = limit() + FIELD_SIZE_EXPIRE_AT;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_EXPIRE_AT;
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
    public Builder set(MqttExpirySignalFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttExpirySignalFW build() {
      if (lastFieldSet < INDEX_EXPIRE_AT) {
        expireAt(DEFAULT_EXPIRE_AT);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
