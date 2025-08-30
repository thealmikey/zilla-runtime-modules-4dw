// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttDataExFW extends Flyweight {
  private static final int FIELD_SIZE_COMPOSITE_ID = BitUtil.SIZE_OF_LONG;

  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_TYPE_ID = BitUtil.SIZE_OF_INT;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int KIND_PUBLISH = 0;

  public static final int FIELD_OFFSET_PUBLISH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SUBSCRIBE = 1;

  public static final int FIELD_OFFSET_SUBSCRIBE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SESSION = 2;

  public static final int FIELD_OFFSET_SESSION = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private MqttPublishDataExFW publishRO;

  private MqttSubscribeDataExFW subscribeRO;

  private MqttSessionDataExFW sessionRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public MqttPublishDataExFW publish() {
    if (publishRO == null) {
      publishRO = new MqttPublishDataExFW();
    }
    return publishRO;
  }

  public MqttSubscribeDataExFW subscribe() {
    if (subscribeRO == null) {
      subscribeRO = new MqttSubscribeDataExFW();
    }
    return subscribeRO;
  }

  public MqttSessionDataExFW session() {
    if (sessionRO == null) {
      sessionRO = new MqttSessionDataExFW();
    }
    return sessionRO;
  }

  @Override
  public MqttDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_PUBLISH: {
        if (publish().tryWrap(buffer, offset + FIELD_OFFSET_PUBLISH, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SUBSCRIBE: {
        if (subscribe().tryWrap(buffer, offset + FIELD_OFFSET_SUBSCRIBE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SESSION: {
        if (session().tryWrap(buffer, offset + FIELD_OFFSET_SESSION, maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public MqttDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_PUBLISH: {
        publish().wrap(buffer, offset + FIELD_OFFSET_PUBLISH, maxLimit);
        break;
      }
      case KIND_SUBSCRIBE: {
        subscribe().wrap(buffer, offset + FIELD_OFFSET_SUBSCRIBE, maxLimit);
        break;
      }
      case KIND_SESSION: {
        session().wrap(buffer, offset + FIELD_OFFSET_SESSION, maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case KIND_PUBLISH: {
        return publish().limit();
      }
      case KIND_SUBSCRIBE: {
        return subscribe().limit();
      }
      case KIND_SESSION: {
        return session().limit();
      }
      default: {
        return offset() + FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_PUBLISH: {
        return String.format("MQTT_DATA_EX [compositeId=%d, typeId=%d, publish=%s]", compositeId(), typeId(), publish());
      }
      case KIND_SUBSCRIBE: {
        return String.format("MQTT_DATA_EX [compositeId=%d, typeId=%d, subscribe=%s]", compositeId(), typeId(), subscribe());
      }
      case KIND_SESSION: {
        return String.format("MQTT_DATA_EX [compositeId=%d, typeId=%d, session=%s]", compositeId(), typeId(), session());
      }
      default: {
        return String.format("MQTT_DATA_EX [typeId=%d]", typeId());
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttDataExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private MqttPublishDataExFW.Builder publishRW;

    private MqttSubscribeDataExFW.Builder subscribeRW;

    private MqttSessionDataExFW.Builder sessionRW;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttDataExFW());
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

    public Builder kind(int value) {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private MqttPublishDataExFW.Builder publish() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (publishRW == null) {
        publishRW = new MqttPublishDataExFW.Builder();
      }
      return publishRW.wrap(buffer(), offset() + FIELD_OFFSET_PUBLISH, newLimit);
    }

    public Builder publish(Consumer<MqttPublishDataExFW.Builder> mutator) {
      kind(KIND_PUBLISH);
      MqttPublishDataExFW.Builder publish = publish();
      mutator.accept(publish);
      limit(publish.build().limit());
      return this;
    }

    public Builder publish(MqttPublishDataExFW field) {
      kind(KIND_PUBLISH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private MqttSubscribeDataExFW.Builder subscribe() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (subscribeRW == null) {
        subscribeRW = new MqttSubscribeDataExFW.Builder();
      }
      return subscribeRW.wrap(buffer(), offset() + FIELD_OFFSET_SUBSCRIBE, newLimit);
    }

    public Builder subscribe(Consumer<MqttSubscribeDataExFW.Builder> mutator) {
      kind(KIND_SUBSCRIBE);
      MqttSubscribeDataExFW.Builder subscribe = subscribe();
      mutator.accept(subscribe);
      limit(subscribe.build().limit());
      return this;
    }

    public Builder subscribe(MqttSubscribeDataExFW field) {
      kind(KIND_SUBSCRIBE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private MqttSessionDataExFW.Builder session() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (sessionRW == null) {
        sessionRW = new MqttSessionDataExFW.Builder();
      }
      return sessionRW.wrap(buffer(), offset() + FIELD_OFFSET_SESSION, newLimit);
    }

    public Builder session(Consumer<MqttSessionDataExFW.Builder> mutator) {
      kind(KIND_SESSION);
      MqttSessionDataExFW.Builder session = session();
      mutator.accept(session);
      limit(session.build().limit());
      return this;
    }

    public Builder session(MqttSessionDataExFW field) {
      kind(KIND_SESSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    @Override
    public MqttDataExFW build() {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      return super.build();
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      return this;
    }
  }
}
