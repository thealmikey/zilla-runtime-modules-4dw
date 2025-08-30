// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSessionStateFW extends Flyweight {
  public static final int FIELD_OFFSET_VERSION = 0;

  private static final int FIELD_SIZE_VERSION = 1;

  public static final int FIELD_OFFSET_SUBSCRIPTIONS = FIELD_OFFSET_VERSION + FIELD_SIZE_VERSION;

  private final Array32FW<MqttTopicFilterFW> subscriptionsRO = new Array32FW<MqttTopicFilterFW>(new MqttTopicFilterFW());

  public int version() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_VERSION) & 0xFF);
  }

  public Array32FW<MqttTopicFilterFW> subscriptions() {
    return subscriptionsRO;
  }

  @Override
  public MqttSessionStateFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    subscriptionsRO.wrap(buffer, offset + FIELD_OFFSET_SUBSCRIPTIONS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSessionStateFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == subscriptionsRO.tryWrap(buffer, offset + FIELD_OFFSET_SUBSCRIPTIONS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return subscriptionsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_SESSION_STATE [version=%d, subscriptions=%s]", version(), subscriptions());
  }

  public static final class Builder extends Flyweight.Builder<MqttSessionStateFW> {
    private static final int INDEX_VERSION = 0;

    public static final int DEFAULT_VERSION = 1;

    private static final int INDEX_SUBSCRIPTIONS = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> subscriptionsRW = new Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>(new MqttTopicFilterFW.Builder(), new MqttTopicFilterFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSessionStateFW());
    }

    public Builder version(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"version\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"version\"", value));
      }
      assert lastFieldSet == INDEX_VERSION - 1;
      int newLimit = limit() + FIELD_SIZE_VERSION;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_VERSION;
      limit(newLimit);
      return this;
    }

    public Builder subscriptions(
        Consumer<Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW>> mutator) {
      if (lastFieldSet < INDEX_VERSION) {
        version(DEFAULT_VERSION);
      }
      assert lastFieldSet == INDEX_SUBSCRIPTIONS - 1;
      Array32FW.Builder<MqttTopicFilterFW.Builder, MqttTopicFilterFW> subscriptionsRW = this.subscriptionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(subscriptionsRW);
      limit(subscriptionsRW.build().limit());
      lastFieldSet = INDEX_SUBSCRIPTIONS;
      return this;
    }

    public Builder subscriptions(Array32FW<MqttTopicFilterFW> field) {
      if (lastFieldSet < INDEX_VERSION) {
        version(DEFAULT_VERSION);
      }
      assert lastFieldSet == INDEX_SUBSCRIPTIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_SUBSCRIPTIONS;
      return this;
    }

    public Builder subscriptionsItem(Consumer<MqttTopicFilterFW.Builder> mutator) {
      if (lastFieldSet < INDEX_VERSION) {
        version(DEFAULT_VERSION);
      }
      assert lastFieldSet >= INDEX_SUBSCRIPTIONS - 1;
      if (lastFieldSet < INDEX_SUBSCRIPTIONS) {
        subscriptionsRW.wrap(buffer(), limit(), maxLimit());
      }
      subscriptionsRW.item(mutator);
      limit(subscriptionsRW.build().limit());
      lastFieldSet = INDEX_SUBSCRIPTIONS;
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
    public Builder set(MqttSessionStateFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSessionStateFW build() {
      if (lastFieldSet < INDEX_SUBSCRIPTIONS) {
        subscriptions(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
