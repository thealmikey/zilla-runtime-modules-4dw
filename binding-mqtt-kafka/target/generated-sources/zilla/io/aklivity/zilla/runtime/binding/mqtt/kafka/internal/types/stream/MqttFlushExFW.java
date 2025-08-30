// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttFlushExFW extends Flyweight {
  private static final int FIELD_SIZE_COMPOSITE_ID = BitUtil.SIZE_OF_LONG;

  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_TYPE_ID = BitUtil.SIZE_OF_INT;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int KIND_SUBSCRIBE = 1;

  public static final int FIELD_OFFSET_SUBSCRIBE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SESSION = 2;

  public static final int FIELD_OFFSET_SESSION = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private MqttSubscribeFlushExFW subscribeRO;

  private MqttSessionFlushExFW sessionRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public MqttSubscribeFlushExFW subscribe() {
    if (subscribeRO == null) {
      subscribeRO = new MqttSubscribeFlushExFW();
    }
    return subscribeRO;
  }

  public MqttSessionFlushExFW session() {
    if (sessionRO == null) {
      sessionRO = new MqttSessionFlushExFW();
    }
    return sessionRO;
  }

  @Override
  public MqttFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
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
  public MqttFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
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
      case KIND_SUBSCRIBE: {
        return String.format("MQTT_FLUSH_EX [compositeId=%d, typeId=%d, subscribe=%s]", compositeId(), typeId(), subscribe());
      }
      case KIND_SESSION: {
        return String.format("MQTT_FLUSH_EX [compositeId=%d, typeId=%d, session=%s]", compositeId(), typeId(), session());
      }
      default: {
        return String.format("MQTT_FLUSH_EX [typeId=%d]", typeId());
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttFlushExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private MqttSubscribeFlushExFW.Builder subscribeRW;

    private MqttSessionFlushExFW.Builder sessionRW;

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttFlushExFW());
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

    private MqttSubscribeFlushExFW.Builder subscribe() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (subscribeRW == null) {
        subscribeRW = new MqttSubscribeFlushExFW.Builder();
      }
      return subscribeRW.wrap(buffer(), offset() + FIELD_OFFSET_SUBSCRIBE, newLimit);
    }

    public Builder subscribe(Consumer<MqttSubscribeFlushExFW.Builder> mutator) {
      kind(KIND_SUBSCRIBE);
      MqttSubscribeFlushExFW.Builder subscribe = subscribe();
      mutator.accept(subscribe);
      limit(subscribe.build().limit());
      return this;
    }

    public Builder subscribe(MqttSubscribeFlushExFW field) {
      kind(KIND_SUBSCRIBE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private MqttSessionFlushExFW.Builder session() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (sessionRW == null) {
        sessionRW = new MqttSessionFlushExFW.Builder();
      }
      return sessionRW.wrap(buffer(), offset() + FIELD_OFFSET_SESSION, newLimit);
    }

    public Builder session(Consumer<MqttSessionFlushExFW.Builder> mutator) {
      kind(KIND_SESSION);
      MqttSessionFlushExFW.Builder session = session();
      mutator.accept(session);
      limit(session.build().limit());
      return this;
    }

    public Builder session(MqttSessionFlushExFW field) {
      kind(KIND_SESSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    @Override
    public MqttFlushExFW build() {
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
