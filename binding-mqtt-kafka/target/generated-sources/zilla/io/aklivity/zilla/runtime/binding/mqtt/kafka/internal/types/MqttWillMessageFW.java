// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttWillMessageFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_DELAY = 0;

  private static final int FIELD_SIZE_DELAY = 4;

  public static final int FIELD_OFFSET_QOS = FIELD_OFFSET_DELAY + FIELD_SIZE_DELAY;

  private static final int FIELD_SIZE_QOS = 1;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_QOS + FIELD_SIZE_QOS;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_EXPIRY_INTERVAL = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_EXPIRY_INTERVAL = 4;

  public static final int FIELD_OFFSET_CONTENT_TYPE = FIELD_OFFSET_EXPIRY_INTERVAL + FIELD_SIZE_EXPIRY_INTERVAL;

  public static final int FIELD_OFFSET_FORMAT = 0;

  public static final int FIELD_OFFSET_RESPONSE_TOPIC = 0;

  public static final int FIELD_OFFSET_LIFETIME_ID = 0;

  public static final int FIELD_OFFSET_WILL_ID = 0;

  public static final int FIELD_OFFSET_CORRELATION = 0;

  public static final int FIELD_OFFSET_PROPERTIES = 0;

  public static final int FIELD_OFFSET_PAYLOAD_SIZE = 0;

  private static final int FIELD_SIZE_PAYLOAD_SIZE = 2;

  private String16FW topicRO = new String16FW();

  private String16FW contentTypeRO = new String16FW();

  private MqttPayloadFormatFW formatRO = new MqttPayloadFormatFW();

  private String16FW responseTopicRO = new String16FW();

  private String16FW lifetimeIdRO = new String16FW();

  private String16FW willIdRO = new String16FW();

  private final MqttBinaryFW correlationRO = new MqttBinaryFW();

  private final Array32FW<MqttUserPropertyFW> propertiesRO = new Array32FW<MqttUserPropertyFW>(new MqttUserPropertyFW());

  public String16FW topic() {
    return topicRO;
  }

  public int delay() {
    return buffer().getInt(topicRO.limit() + FIELD_OFFSET_DELAY);
  }

  public int qos() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_QOS) & 0xFF);
  }

  public int flags() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int expiryInterval() {
    return buffer().getInt(topicRO.limit() + FIELD_OFFSET_EXPIRY_INTERVAL);
  }

  public String16FW contentType() {
    return contentTypeRO;
  }

  public MqttPayloadFormatFW format() {
    return formatRO;
  }

  public String16FW responseTopic() {
    return responseTopicRO;
  }

  public String16FW lifetimeId() {
    return lifetimeIdRO;
  }

  public String16FW willId() {
    return willIdRO;
  }

  public MqttBinaryFW correlation() {
    return correlationRO;
  }

  public Array32FW<MqttUserPropertyFW> properties() {
    return propertiesRO;
  }

  public int payloadSize() {
    return (int)(buffer().getShort(propertiesRO.limit() + FIELD_OFFSET_PAYLOAD_SIZE) & 0xFFFF);
  }

  @Override
  public MqttWillMessageFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    contentTypeRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_CONTENT_TYPE, maxLimit);
    formatRO.wrap(buffer, contentTypeRO.limit() + FIELD_OFFSET_FORMAT, maxLimit);
    responseTopicRO.wrap(buffer, formatRO.limit() + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit);
    lifetimeIdRO.wrap(buffer, responseTopicRO.limit() + FIELD_OFFSET_LIFETIME_ID, maxLimit);
    willIdRO.wrap(buffer, lifetimeIdRO.limit() + FIELD_OFFSET_WILL_ID, maxLimit);
    correlationRO.wrap(buffer, willIdRO.limit() + FIELD_OFFSET_CORRELATION, maxLimit);
    propertiesRO.wrap(buffer, correlationRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttWillMessageFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == contentTypeRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_CONTENT_TYPE, maxLimit)) {
      return null;
    }
    if (null == formatRO.tryWrap(buffer, contentTypeRO.limit() + FIELD_OFFSET_FORMAT, maxLimit)) {
      return null;
    }
    if (null == responseTopicRO.tryWrap(buffer, formatRO.limit() + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit)) {
      return null;
    }
    if (null == lifetimeIdRO.tryWrap(buffer, responseTopicRO.limit() + FIELD_OFFSET_LIFETIME_ID, maxLimit)) {
      return null;
    }
    if (null == willIdRO.tryWrap(buffer, lifetimeIdRO.limit() + FIELD_OFFSET_WILL_ID, maxLimit)) {
      return null;
    }
    if (null == correlationRO.tryWrap(buffer, willIdRO.limit() + FIELD_OFFSET_CORRELATION, maxLimit)) {
      return null;
    }
    if (null == propertiesRO.tryWrap(buffer, correlationRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return propertiesRO.limit() + FIELD_OFFSET_PAYLOAD_SIZE + FIELD_SIZE_PAYLOAD_SIZE;
  }

  @Override
  public String toString() {
    return String.format("MQTT_WILL_MESSAGE [topic=%s, delay=%d, qos=%d, flags=%d, expiryInterval=%d, contentType=%s, format=%s, responseTopic=%s, lifetimeId=%s, willId=%s, correlation=%s, properties=%s, payloadSize=%d]", topicRO.asString(), delay(), qos(), flags(), expiryInterval(), contentTypeRO.asString(), format(), responseTopicRO.asString(), lifetimeIdRO.asString(), willIdRO.asString(), correlation(), properties(), payloadSize());
  }

  public static final class Builder extends Flyweight.Builder<MqttWillMessageFW> {
    private static final int INDEX_TOPIC = 0;

    public static final String DEFAULT_TOPIC = null;

    private static final int INDEX_DELAY = 1;

    public static final int DEFAULT_DELAY = 0;

    private static final int INDEX_QOS = 2;

    public static final int DEFAULT_QOS = 0;

    private static final int INDEX_FLAGS = 3;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_EXPIRY_INTERVAL = 4;

    public static final int DEFAULT_EXPIRY_INTERVAL = -1;

    private static final int INDEX_CONTENT_TYPE = 5;

    public static final String DEFAULT_CONTENT_TYPE = null;

    private static final int INDEX_FORMAT = 6;

    public static final MqttPayloadFormat DEFAULT_FORMAT = MqttPayloadFormat.NONE;

    private static final int INDEX_RESPONSE_TOPIC = 7;

    public static final String DEFAULT_RESPONSE_TOPIC = null;

    private static final int INDEX_LIFETIME_ID = 8;

    public static final String DEFAULT_LIFETIME_ID = null;

    private static final int INDEX_WILL_ID = 9;

    public static final String DEFAULT_WILL_ID = null;

    private static final int INDEX_CORRELATION = 10;

    private static final int INDEX_PROPERTIES = 11;

    private static final int INDEX_PAYLOAD_SIZE = 12;

    private static final int FIELD_COUNT = 13;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final String16FW.Builder contentTypeRW = new String16FW.Builder();

    private final MqttPayloadFormatFW.Builder formatRW = new MqttPayloadFormatFW.Builder();

    private final String16FW.Builder responseTopicRW = new String16FW.Builder();

    private final String16FW.Builder lifetimeIdRW = new String16FW.Builder();

    private final String16FW.Builder willIdRW = new String16FW.Builder();

    private final MqttBinaryFW.Builder correlationRW = new MqttBinaryFW.Builder();

    private final Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW> propertiesRW = new Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW>(new MqttUserPropertyFW.Builder(), new MqttUserPropertyFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttWillMessageFW());
    }

    private String16FW.Builder topic() {
      assert lastFieldSet == INDEX_TOPIC - 1;
      return topicRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topic(String value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(String16FW value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicRW = topic();
      topicRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder delay(int value) {
      if (lastFieldSet < INDEX_TOPIC) {
        topic((String) null);
      }
      assert lastFieldSet == INDEX_DELAY - 1;
      int newLimit = limit() + FIELD_SIZE_DELAY;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DELAY;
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
      if (lastFieldSet < INDEX_DELAY) {
        delay(DEFAULT_DELAY);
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

    public Builder expiryInterval(int value) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_EXPIRY_INTERVAL - 1;
      int newLimit = limit() + FIELD_SIZE_EXPIRY_INTERVAL;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_EXPIRY_INTERVAL;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder contentType() {
      if (lastFieldSet < INDEX_EXPIRY_INTERVAL) {
        expiryInterval(DEFAULT_EXPIRY_INTERVAL);
      }
      assert lastFieldSet == INDEX_CONTENT_TYPE - 1;
      return contentTypeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder contentType(String value) {
      String16FW.Builder contentTypeRW = contentType();
      contentTypeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CONTENT_TYPE;
      limit(contentTypeRW.build().limit());
      return this;
    }

    public Builder contentType(String16FW value) {
      String16FW.Builder contentTypeRW = contentType();
      contentTypeRW.set(value);
      lastFieldSet = INDEX_CONTENT_TYPE;
      limit(contentTypeRW.build().limit());
      return this;
    }

    public Builder contentType(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder contentTypeRW = contentType();
      contentTypeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CONTENT_TYPE;
      limit(contentTypeRW.build().limit());
      return this;
    }

    public Builder format(Consumer<MqttPayloadFormatFW.Builder> mutator) {
      if (lastFieldSet < INDEX_CONTENT_TYPE) {
        contentType((String) null);
      }
      assert lastFieldSet == INDEX_FORMAT - 1;
      MqttPayloadFormatFW.Builder formatRW = this.formatRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(formatRW);
      limit(formatRW.build().limit());
      lastFieldSet = INDEX_FORMAT;
      return this;
    }

    public Builder format(MqttPayloadFormatFW field) {
      if (lastFieldSet < INDEX_CONTENT_TYPE) {
        contentType((String) null);
      }
      assert lastFieldSet == INDEX_FORMAT - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_FORMAT;
      return this;
    }

    private String16FW.Builder responseTopic() {
      if (lastFieldSet < INDEX_FORMAT) {
        format(b -> b.set(DEFAULT_FORMAT));
      }
      assert lastFieldSet == INDEX_RESPONSE_TOPIC - 1;
      return responseTopicRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder responseTopic(String value) {
      String16FW.Builder responseTopicRW = responseTopic();
      responseTopicRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_RESPONSE_TOPIC;
      limit(responseTopicRW.build().limit());
      return this;
    }

    public Builder responseTopic(String16FW value) {
      String16FW.Builder responseTopicRW = responseTopic();
      responseTopicRW.set(value);
      lastFieldSet = INDEX_RESPONSE_TOPIC;
      limit(responseTopicRW.build().limit());
      return this;
    }

    public Builder responseTopic(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder responseTopicRW = responseTopic();
      responseTopicRW.set(buffer, offset, length);
      lastFieldSet = INDEX_RESPONSE_TOPIC;
      limit(responseTopicRW.build().limit());
      return this;
    }

    private String16FW.Builder lifetimeId() {
      if (lastFieldSet < INDEX_RESPONSE_TOPIC) {
        responseTopic((String) null);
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

    public Builder correlation(Consumer<MqttBinaryFW.Builder> mutator) {
      if (lastFieldSet < INDEX_WILL_ID) {
        willId((String) null);
      }
      assert lastFieldSet == INDEX_CORRELATION - 1;
      MqttBinaryFW.Builder correlationRW = this.correlationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(correlationRW);
      limit(correlationRW.build().limit());
      lastFieldSet = INDEX_CORRELATION;
      return this;
    }

    public Builder correlation(MqttBinaryFW field) {
      if (lastFieldSet < INDEX_WILL_ID) {
        willId((String) null);
      }
      assert lastFieldSet == INDEX_CORRELATION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CORRELATION;
      return this;
    }

    public Builder properties(
        Consumer<Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW>> mutator) {
      if (lastFieldSet < INDEX_CORRELATION) {
        correlation(b -> { });
      }
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW> propertiesRW = this.propertiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(propertiesRW);
      limit(propertiesRW.build().limit());
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder properties(Array32FW<MqttUserPropertyFW> field) {
      if (lastFieldSet < INDEX_CORRELATION) {
        correlation(b -> { });
      }
      assert lastFieldSet == INDEX_PROPERTIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder propertiesItem(Consumer<MqttUserPropertyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_CORRELATION) {
        correlation(b -> { });
      }
      assert lastFieldSet >= INDEX_PROPERTIES - 1;
      if (lastFieldSet < INDEX_PROPERTIES) {
        propertiesRW.wrap(buffer(), limit(), maxLimit());
      }
      propertiesRW.item(mutator);
      limit(propertiesRW.build().limit());
      lastFieldSet = INDEX_PROPERTIES;
      return this;
    }

    public Builder payloadSize(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"payloadSize\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"payloadSize\"", value));
      }
      if (lastFieldSet < INDEX_PROPERTIES) {
        properties(b -> { });
      }
      assert lastFieldSet == INDEX_PAYLOAD_SIZE - 1;
      int newLimit = limit() + FIELD_SIZE_PAYLOAD_SIZE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_PAYLOAD_SIZE;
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
    public Builder set(MqttWillMessageFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttWillMessageFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
