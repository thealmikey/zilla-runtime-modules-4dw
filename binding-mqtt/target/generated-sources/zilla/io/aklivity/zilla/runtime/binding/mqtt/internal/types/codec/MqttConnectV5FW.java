// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttConnectV5FW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE_AND_FLAGS = 0;

  private static final int FIELD_SIZE_TYPE_AND_FLAGS = 1;

  public static final int FIELD_OFFSET_REMAINING_LENGTH = FIELD_OFFSET_TYPE_AND_FLAGS + FIELD_SIZE_TYPE_AND_FLAGS;

  public static final int FIELD_OFFSET_PROTOCOL_NAME = 0;

  public static final int FIELD_OFFSET_PROTOCOL_VERSION = 0;

  private static final int FIELD_SIZE_PROTOCOL_VERSION = 1;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_PROTOCOL_VERSION + FIELD_SIZE_PROTOCOL_VERSION;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_KEEP_ALIVE = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_KEEP_ALIVE = 2;

  public static final int FIELD_OFFSET_PROPERTIES = FIELD_OFFSET_KEEP_ALIVE + FIELD_SIZE_KEEP_ALIVE;

  public static final int FIELD_OFFSET_CLIENT_ID = 0;

  private final Varuint32FW remainingLengthRO = new Varuint32FW();

  private final String16FW protocolNameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final MqttPropertiesFW propertiesRO = new MqttPropertiesFW();

  private final String16FW clientIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int typeAndFlags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_TYPE_AND_FLAGS) & 0xFF);
  }

  public int remainingLength() {
    return remainingLengthRO.value();
  }

  public String16FW protocolName() {
    return protocolNameRO;
  }

  public int protocolVersion() {
    return (int)(buffer().getByte(protocolNameRO.limit() + FIELD_OFFSET_PROTOCOL_VERSION) & 0xFF);
  }

  public int flags() {
    return (int)(buffer().getByte(protocolNameRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int keepAlive() {
    return (int)(buffer().getShort(protocolNameRO.limit() + FIELD_OFFSET_KEEP_ALIVE, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public MqttPropertiesFW properties() {
    return propertiesRO;
  }

  public String16FW clientId() {
    return clientIdRO;
  }

  @Override
  public MqttConnectV5FW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    remainingLengthRO.wrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit);
    protocolNameRO.wrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_PROTOCOL_NAME, maxLimit);
    propertiesRO.wrap(buffer, protocolNameRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit);
    clientIdRO.wrap(buffer, propertiesRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttConnectV5FW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == remainingLengthRO.tryWrap(buffer, offset + FIELD_OFFSET_REMAINING_LENGTH, maxLimit)) {
      return null;
    }
    if (null == protocolNameRO.tryWrap(buffer, remainingLengthRO.limit() + FIELD_OFFSET_PROTOCOL_NAME, maxLimit)) {
      return null;
    }
    if (null == propertiesRO.tryWrap(buffer, protocolNameRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit)) {
      return null;
    }
    if (null == clientIdRO.tryWrap(buffer, propertiesRO.limit() + FIELD_OFFSET_CLIENT_ID, maxLimit)) {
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
    return String.format("MQTT_CONNECT_V5 [typeAndFlags=%d, remainingLength=%s, protocolName=%s, protocolVersion=%d, flags=%d, keepAlive=%d, properties=%s, clientId=%s]", typeAndFlags(), remainingLength(), protocolNameRO.asString(), protocolVersion(), flags(), keepAlive(), properties(), clientIdRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttConnectV5FW> {
    private static final int INDEX_TYPE_AND_FLAGS = 0;

    private static final int INDEX_REMAINING_LENGTH = 1;

    private static final int INDEX_PROTOCOL_NAME = 2;

    private static final int INDEX_PROTOCOL_VERSION = 3;

    private static final int INDEX_FLAGS = 4;

    private static final int INDEX_KEEP_ALIVE = 5;

    private static final int INDEX_PROPERTIES = 6;

    private static final int INDEX_CLIENT_ID = 7;

    private static final int FIELD_COUNT = 8;

    private final Varuint32FW.Builder remainingLengthRW = new Varuint32FW.Builder();

    private final String16FW.Builder protocolNameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final MqttPropertiesFW.Builder propertiesRW = new MqttPropertiesFW.Builder();

    private final String16FW.Builder clientIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttConnectV5FW());
    }

    public Builder typeAndFlags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"typeAndFlags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"typeAndFlags\"", value));
      }
      assert lastFieldSet == INDEX_TYPE_AND_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_AND_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_TYPE_AND_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder remainingLength(int value) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(int value, int padding) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      Varuint32FW.Builder remainingLengthRW = this.remainingLengthRW.wrap(buffer(), limit(), maxLimit());
      remainingLengthRW.set(value, padding);
      limit(remainingLengthRW.build().limit());
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    public Builder remainingLength(Varuint32FW field) {
      assert lastFieldSet == INDEX_REMAINING_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_REMAINING_LENGTH;
      return this;
    }

    private String16FW.Builder protocolName() {
      assert lastFieldSet == INDEX_PROTOCOL_NAME - 1;
      return protocolNameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder protocolName(String value) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    public Builder protocolName(String16FW value) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(value);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    public Builder protocolName(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    public Builder protocolVersion(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"protocolVersion\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"protocolVersion\"", value));
      }
      assert lastFieldSet == INDEX_PROTOCOL_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_PROTOCOL_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_PROTOCOL_VERSION;
      limit(newLimit);
      return this;
    }

    public Builder flags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flags\"", value));
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder keepAlive(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"keepAlive\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"keepAlive\"", value));
      }
      assert lastFieldSet == INDEX_KEEP_ALIVE - 1;
      int newLimit = limit() + FIELD_SIZE_KEEP_ALIVE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF), ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_KEEP_ALIVE;
      limit(newLimit);
      return this;
    }

    public Builder properties(Consumer<MqttPropertiesFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      MqttPropertiesFW.Builder propertiesRW = this.propertiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(propertiesRW);
      limit(propertiesRW.build().limit());
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder properties(MqttPropertiesFW field) {
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    private String16FW.Builder clientId() {
      if (lastFieldSet < INDEX_PROPERTIES) {
        properties(b -> { });
      }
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
    public Builder set(MqttConnectV5FW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttConnectV5FW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
