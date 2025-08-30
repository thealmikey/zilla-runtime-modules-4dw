// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttTopicFilterFW extends Flyweight {
  public static final int FIELD_OFFSET_SUBSCRIPTION_ID = 0;

  private static final int FIELD_SIZE_SUBSCRIPTION_ID = 4;

  public static final int FIELD_OFFSET_QOS = FIELD_OFFSET_SUBSCRIPTION_ID + FIELD_SIZE_SUBSCRIPTION_ID;

  private static final int FIELD_SIZE_QOS = 1;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_QOS + FIELD_SIZE_QOS;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_REASON_CODE = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_REASON_CODE = 1;

  public static final int FIELD_OFFSET_PATTERN = FIELD_OFFSET_REASON_CODE + FIELD_SIZE_REASON_CODE;

  private final String16FW patternRO = new String16FW();

  public long subscriptionId() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_SUBSCRIPTION_ID) & 0xFFFF_FFFFL);
  }

  public int qos() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_QOS) & 0xFF);
  }

  public int flags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int reasonCode() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_REASON_CODE) & 0xFF);
  }

  public String16FW pattern() {
    return patternRO;
  }

  @Override
  public MqttTopicFilterFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    patternRO.wrap(buffer, offset + FIELD_OFFSET_PATTERN, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttTopicFilterFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == patternRO.tryWrap(buffer, offset + FIELD_OFFSET_PATTERN, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return patternRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_TOPIC_FILTER [subscriptionId=%d, qos=%d, flags=%d, reasonCode=%d, pattern=%s]", subscriptionId(), qos(), flags(), reasonCode(), patternRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<MqttTopicFilterFW> {
    private static final int INDEX_SUBSCRIPTION_ID = 0;

    public static final long DEFAULT_SUBSCRIPTION_ID = 0;

    private static final int INDEX_QOS = 1;

    public static final int DEFAULT_QOS = 0;

    private static final int INDEX_FLAGS = 2;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_REASON_CODE = 3;

    public static final int DEFAULT_REASON_CODE = 0;

    private static final int INDEX_PATTERN = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder patternRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttTopicFilterFW());
    }

    public Builder subscriptionId(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"subscriptionId\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"subscriptionId\"", value));
      }
      assert lastFieldSet == INDEX_SUBSCRIPTION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_SUBSCRIPTION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      lastFieldSet = INDEX_SUBSCRIPTION_ID;
      limit(newLimit);
      return this;
    }

    public Builder qos(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"qos\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"qos\"", value));
      }
      if (lastFieldSet < INDEX_SUBSCRIPTION_ID) {
        subscriptionId(DEFAULT_SUBSCRIPTION_ID);
      }
      assert lastFieldSet == INDEX_QOS - 1;
      int newLimit = limit() + FIELD_SIZE_QOS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_QOS;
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
      if (lastFieldSet < INDEX_QOS) {
        qos(DEFAULT_QOS);
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder reasonCode(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"reasonCode\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"reasonCode\"", value));
      }
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_REASON_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_REASON_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_REASON_CODE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder pattern() {
      if (lastFieldSet < INDEX_REASON_CODE) {
        reasonCode(DEFAULT_REASON_CODE);
      }
      assert lastFieldSet == INDEX_PATTERN - 1;
      return patternRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder pattern(String value) {
      String16FW.Builder patternRW = pattern();
      patternRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PATTERN;
      limit(patternRW.build().limit());
      return this;
    }

    public Builder pattern(String16FW value) {
      String16FW.Builder patternRW = pattern();
      patternRW.set(value);
      lastFieldSet = INDEX_PATTERN;
      limit(patternRW.build().limit());
      return this;
    }

    public Builder pattern(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder patternRW = pattern();
      patternRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PATTERN;
      limit(patternRW.build().limit());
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
    public Builder set(MqttTopicFilterFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttTopicFilterFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
