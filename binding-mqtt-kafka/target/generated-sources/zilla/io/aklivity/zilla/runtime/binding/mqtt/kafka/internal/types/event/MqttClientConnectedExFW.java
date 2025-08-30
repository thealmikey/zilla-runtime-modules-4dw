// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.event;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttClientConnectedExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_IDENTITY = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  private final String8FW identityRO = new String8FW();

  private final String8FW clientIdRO = new String8FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String8FW identity() {
    return identityRO;
  }

  public String8FW clientId() {
    return clientIdRO;
  }

  @Override
  public MqttClientConnectedExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    identityRO.wrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit);
    clientIdRO.wrap(buffer, identityRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttClientConnectedExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == identityRO.tryWrap(buffer, offset + FIELD_OFFSET_IDENTITY, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, identityRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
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
    return String.format("MQTT_CLIENT_CONNECTED_EX [compositeId=%d, typeId=%d, identity=%s, clientId=%s]", compositeId(), typeId(), identityRO.asString(), clientIdRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttClientConnectedExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_IDENTITY = 2;

    private static final int INDEX_CLIENT_ID = 3;

    private static final int FIELD_COUNT = 4;

    private final String8FW.Builder identityRW = new String8FW.Builder();

    private final String8FW.Builder clientIdRW = new String8FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttClientConnectedExFW());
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

    private String8FW.Builder identity() {
      assert lastFieldSet == INDEX_IDENTITY - 1;
      return identityRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder identity(String value) {
      String8FW.Builder identityRW = identity();
      identityRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    public Builder identity(String8FW value) {
      String8FW.Builder identityRW = identity();
      identityRW.set(value);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    public Builder identity(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder identityRW = identity();
      identityRW.set(buffer, offset, length);
      lastFieldSet = INDEX_IDENTITY;
      limit(identityRW.build().limit());
      return this;
    }

    private String8FW.Builder clientId() {
      assert lastFieldSet == INDEX_CLIENT_ID - 1;
      return clientIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clientId(String value) {
      String8FW.Builder clientIdRW = clientId();
      clientIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(String8FW value) {
      String8FW.Builder clientIdRW = clientId();
      clientIdRW.set(value);
      lastFieldSet = INDEX_CLIENT_ID;
      limit(clientIdRW.build().limit());
      return this;
    }

    public Builder clientId(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder clientIdRW = clientId();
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
    public Builder set(MqttClientConnectedExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttClientConnectedExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
