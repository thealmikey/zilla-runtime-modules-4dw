// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttWillSignalFW extends Flyweight {
  public static final int FIELD_OFFSET_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  public static final int FIELD_OFFSET_DELAY = 0;

  private static final int FIELD_SIZE_DELAY = 4;

  public static final int FIELD_OFFSET_DELIVER_AT = FIELD_OFFSET_DELAY + FIELD_SIZE_DELAY;

  private static final int FIELD_SIZE_DELIVER_AT = 8;

  public static final int FIELD_OFFSET_LIFETIME_ID = FIELD_OFFSET_DELIVER_AT + FIELD_SIZE_DELIVER_AT;

  public static final int FIELD_OFFSET_WILL_ID = 0;

  private final String16FW instanceIdRO = new String16FW();

  private final String16FW clientIdRO = new String16FW();

  private String16FW lifetimeIdRO = new String16FW();

  private String16FW willIdRO = new String16FW();

  public String16FW instanceId() {
    return instanceIdRO;
  }

  public String16FW clientId() {
    return clientIdRO;
  }

  public int delay() {
    return buffer().getInt(clientIdRO.limit() + FIELD_OFFSET_DELAY);
  }

  public long deliverAt() {
    return buffer().getLong(clientIdRO.limit() + FIELD_OFFSET_DELIVER_AT);
  }

  public String16FW lifetimeId() {
    return lifetimeIdRO;
  }

  public String16FW willId() {
    return willIdRO;
  }

  @Override
  public MqttWillSignalFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    instanceIdRO.wrap(buffer, offset + FIELD_OFFSET_INSTANCE_ID, maxLimit);
    clientIdRO.wrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit);
    lifetimeIdRO.wrap(buffer, clientIdRO.limit() + FIELD_OFFSET_LIFETIME_ID, maxLimit);
    willIdRO.wrap(buffer, lifetimeIdRO.limit() + FIELD_OFFSET_WILL_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttWillSignalFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == instanceIdRO.tryWrap(buffer, offset + FIELD_OFFSET_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
      return null;
    }
    if (null == lifetimeIdRO.tryWrap(buffer, clientIdRO.limit() + FIELD_OFFSET_LIFETIME_ID, maxLimit)) {
      return null;
    }
    if (null == willIdRO.tryWrap(buffer, lifetimeIdRO.limit() + FIELD_OFFSET_WILL_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return willIdRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_WILL_SIGNAL [instanceId=%s, clientId=%s, delay=%d, deliverAt=%d, lifetimeId=%s, willId=%s]", instanceIdRO.asString(), clientIdRO.asString(), delay(), deliverAt(), lifetimeIdRO.asString(), willIdRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttWillSignalFW> {
    private static final int INDEX_INSTANCE_ID = 0;

    private static final int INDEX_CLIENT_ID = 1;

    private static final int INDEX_DELAY = 2;

    public static final int DEFAULT_DELAY = 0;

    private static final int INDEX_DELIVER_AT = 3;

    public static final long DEFAULT_DELIVER_AT = -1;

    private static final int INDEX_LIFETIME_ID = 4;

    public static final String DEFAULT_LIFETIME_ID = null;

    private static final int INDEX_WILL_ID = 5;

    public static final String DEFAULT_WILL_ID = null;

    private static final int FIELD_COUNT = 6;

    private final String16FW.Builder instanceIdRW = new String16FW.Builder();

    private final String16FW.Builder clientIdRW = new String16FW.Builder();

    private final String16FW.Builder lifetimeIdRW = new String16FW.Builder();

    private final String16FW.Builder willIdRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttWillSignalFW());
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

    public Builder deliverAt(long value) {
      if (lastFieldSet < INDEX_DELAY) {
        delay(DEFAULT_DELAY);
      }
      assert lastFieldSet == INDEX_DELIVER_AT - 1;
      int newLimit = limit() + FIELD_SIZE_DELIVER_AT;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_DELIVER_AT;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder lifetimeId() {
      if (lastFieldSet < INDEX_DELIVER_AT) {
        deliverAt(DEFAULT_DELIVER_AT);
      }
      assert lastFieldSet == INDEX_LIFETIME_ID - 1;
      return lifetimeIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder lifetimeId(String value) {
      String16FW.Builder lifetimeIdRW = lifetimeId();
      lifetimeIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_LIFETIME_ID;
      limit(lifetimeIdRW.build().limit());
      return this;
    }

    public Builder lifetimeId(String16FW value) {
      String16FW.Builder lifetimeIdRW = lifetimeId();
      lifetimeIdRW.set(value);
      lastFieldSet = INDEX_LIFETIME_ID;
      limit(lifetimeIdRW.build().limit());
      return this;
    }

    public Builder lifetimeId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder lifetimeIdRW = lifetimeId();
      lifetimeIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_LIFETIME_ID;
      limit(lifetimeIdRW.build().limit());
      return this;
    }

    private String16FW.Builder willId() {
      if (lastFieldSet < INDEX_LIFETIME_ID) {
        lifetimeId((String) null);
      }
      assert lastFieldSet == INDEX_WILL_ID - 1;
      return willIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder willId(String value) {
      String16FW.Builder willIdRW = willId();
      willIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_WILL_ID;
      limit(willIdRW.build().limit());
      return this;
    }

    public Builder willId(String16FW value) {
      String16FW.Builder willIdRW = willId();
      willIdRW.set(value);
      lastFieldSet = INDEX_WILL_ID;
      limit(willIdRW.build().limit());
      return this;
    }

    public Builder willId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder willIdRW = willId();
      willIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_WILL_ID;
      limit(willIdRW.build().limit());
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
    public Builder set(MqttWillSignalFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttWillSignalFW build() {
      if (lastFieldSet < INDEX_WILL_ID) {
        willId((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
