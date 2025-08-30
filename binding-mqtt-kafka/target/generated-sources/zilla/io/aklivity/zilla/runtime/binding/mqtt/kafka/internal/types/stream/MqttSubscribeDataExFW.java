// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttBinaryFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttPayloadFormat;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttPayloadFormatFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.MqttUserPropertyFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Varuint32FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_DEFERRED = 0;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_TOPIC = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  public static final int FIELD_OFFSET_PACKET_ID = 0;

  private static final int FIELD_SIZE_PACKET_ID = 2;

  public static final int FIELD_OFFSET_QOS = FIELD_OFFSET_PACKET_ID + FIELD_SIZE_PACKET_ID;

  private static final int FIELD_SIZE_QOS = 1;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_QOS + FIELD_SIZE_QOS;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_SUBSCRIPTION_IDS = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  public static final int FIELD_OFFSET_EXPIRY_INTERVAL = 0;

  private static final int FIELD_SIZE_EXPIRY_INTERVAL = 4;

  public static final int FIELD_OFFSET_CONTENT_TYPE = FIELD_OFFSET_EXPIRY_INTERVAL + FIELD_SIZE_EXPIRY_INTERVAL;

  public static final int FIELD_OFFSET_FORMAT = 0;

  public static final int FIELD_OFFSET_RESPONSE_TOPIC = 0;

  public static final int FIELD_OFFSET_CORRELATION = 0;

  public static final int FIELD_OFFSET_PROPERTIES = 0;

  private String16FW topicRO = new String16FW();

  private final Array32FW<Varuint32FW> subscriptionIdsRO = new Array32FW<Varuint32FW>(new Varuint32FW());

  private String16FW contentTypeRO = new String16FW();

  private MqttPayloadFormatFW formatRO = new MqttPayloadFormatFW();

  private String16FW responseTopicRO = new String16FW();

  private final MqttBinaryFW correlationRO = new MqttBinaryFW();

  private final Array32FW<MqttUserPropertyFW> propertiesRO = new Array32FW<MqttUserPropertyFW>(new MqttUserPropertyFW());

  public int deferred() {
    return buffer().getInt(offset() + FIELD_OFFSET_DEFERRED);
  }

  public String16FW topic() {
    return topicRO;
  }

  public int packetId() {
    return (int)(buffer().getShort(topicRO.limit() + FIELD_OFFSET_PACKET_ID) & 0xFFFF);
  }

  public int qos() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_QOS) & 0xFF);
  }

  public int flags() {
    return (int)(buffer().getByte(topicRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public Array32FW<Varuint32FW> subscriptionIds() {
    return subscriptionIdsRO;
  }

  public int expiryInterval() {
    return buffer().getInt(subscriptionIdsRO.limit() + FIELD_OFFSET_EXPIRY_INTERVAL);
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

  public MqttBinaryFW correlation() {
    return correlationRO;
  }

  public Array32FW<MqttUserPropertyFW> properties() {
    return propertiesRO;
  }

  @Override
  public MqttSubscribeDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    subscriptionIdsRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_SUBSCRIPTION_IDS, maxLimit);
    contentTypeRO.wrap(buffer, subscriptionIdsRO.limit() + FIELD_OFFSET_CONTENT_TYPE, maxLimit);
    formatRO.wrap(buffer, contentTypeRO.limit() + FIELD_OFFSET_FORMAT, maxLimit);
    responseTopicRO.wrap(buffer, formatRO.limit() + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit);
    correlationRO.wrap(buffer, responseTopicRO.limit() + FIELD_OFFSET_CORRELATION, maxLimit);
    propertiesRO.wrap(buffer, correlationRO.limit() + FIELD_OFFSET_PROPERTIES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribeDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == subscriptionIdsRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_SUBSCRIPTION_IDS, maxLimit)) {
      return null;
    }
    if (null == contentTypeRO.tryWrap(buffer, subscriptionIdsRO.limit() + FIELD_OFFSET_CONTENT_TYPE, maxLimit)) {
      return null;
    }
    if (null == formatRO.tryWrap(buffer, contentTypeRO.limit() + FIELD_OFFSET_FORMAT, maxLimit)) {
      return null;
    }
    if (null == responseTopicRO.tryWrap(buffer, formatRO.limit() + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit)) {
      return null;
    }
    if (null == correlationRO.tryWrap(buffer, responseTopicRO.limit() + FIELD_OFFSET_CORRELATION, maxLimit)) {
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
    return propertiesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_SUBSCRIBE_DATA_EX [deferred=%d, topic=%s, packetId=%d, qos=%d, flags=%d, subscriptionIds=%s, expiryInterval=%d, contentType=%s, format=%s, responseTopic=%s, correlation=%s, properties=%s]", deferred(), topicRO.asString(), packetId(), qos(), flags(), subscriptionIds(), expiryInterval(), contentTypeRO.asString(), format(), responseTopicRO.asString(), correlation(), properties());
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeDataExFW> {
    private static final int INDEX_DEFERRED = 0;

    public static final int DEFAULT_DEFERRED = 0;

    private static final int INDEX_TOPIC = 1;

    public static final String DEFAULT_TOPIC = null;

    private static final int INDEX_PACKET_ID = 2;

    public static final int DEFAULT_PACKET_ID = 0;

    private static final int INDEX_QOS = 3;

    public static final int DEFAULT_QOS = 0;

    private static final int INDEX_FLAGS = 4;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_SUBSCRIPTION_IDS = 5;

    private static final int INDEX_EXPIRY_INTERVAL = 6;

    public static final int DEFAULT_EXPIRY_INTERVAL = -1;

    private static final int INDEX_CONTENT_TYPE = 7;

    public static final String DEFAULT_CONTENT_TYPE = null;

    private static final int INDEX_FORMAT = 8;

    public static final MqttPayloadFormat DEFAULT_FORMAT = MqttPayloadFormat.NONE;

    private static final int INDEX_RESPONSE_TOPIC = 9;

    public static final String DEFAULT_RESPONSE_TOPIC = null;

    private static final int INDEX_CORRELATION = 10;

    private static final int INDEX_PROPERTIES = 11;

    private static final int FIELD_COUNT = 12;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final Array32FW.Builder<Varuint32FW.Builder, Varuint32FW> subscriptionIdsRW = new Array32FW.Builder<Varuint32FW.Builder, Varuint32FW>(new Varuint32FW.Builder(), new Varuint32FW());

    private final String16FW.Builder contentTypeRW = new String16FW.Builder();

    private final MqttPayloadFormatFW.Builder formatRW = new MqttPayloadFormatFW.Builder();

    private final String16FW.Builder responseTopicRW = new String16FW.Builder();

    private final MqttBinaryFW.Builder correlationRW = new MqttBinaryFW.Builder();

    private final Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW> propertiesRW = new Array32FW.Builder<MqttUserPropertyFW.Builder, MqttUserPropertyFW>(new MqttUserPropertyFW.Builder(), new MqttUserPropertyFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribeDataExFW());
    }

    public Builder deferred(int value) {
      assert lastFieldSet == INDEX_DEFERRED - 1;
      int newLimit = limit() + FIELD_SIZE_DEFERRED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DEFERRED;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder topic() {
      if (lastFieldSet < INDEX_DEFERRED) {
        deferred(DEFAULT_DEFERRED);
      }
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

    public Builder packetId(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"packetId\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"packetId\"", value));
      }
      if (lastFieldSet < INDEX_TOPIC) {
        topic((String) null);
      }
      assert lastFieldSet == INDEX_PACKET_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PACKET_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_PACKET_ID;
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
      if (lastFieldSet < INDEX_PACKET_ID) {
        packetId(DEFAULT_PACKET_ID);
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

    public Builder subscriptionIds(
        Consumer<Array32FW.Builder<Varuint32FW.Builder, Varuint32FW>> mutator) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_SUBSCRIPTION_IDS - 1;
      Array32FW.Builder<Varuint32FW.Builder, Varuint32FW> subscriptionIdsRW = this.subscriptionIdsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(subscriptionIdsRW);
      limit(subscriptionIdsRW.build().limit());
      lastFieldSet = INDEX_SUBSCRIPTION_IDS;
      return this;
    }

    public Builder subscriptionIds(Array32FW<Varuint32FW> field) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_SUBSCRIPTION_IDS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_SUBSCRIPTION_IDS;
      return this;
    }

    public Builder subscriptionIdsItem(Consumer<Varuint32FW.Builder> mutator) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet >= INDEX_SUBSCRIPTION_IDS - 1;
      if (lastFieldSet < INDEX_SUBSCRIPTION_IDS) {
        subscriptionIdsRW.wrap(buffer(), limit(), maxLimit());
      }
      subscriptionIdsRW.item(mutator);
      limit(subscriptionIdsRW.build().limit());
      lastFieldSet = INDEX_SUBSCRIPTION_IDS;
      return this;
    }

    public Builder expiryInterval(int value) {
      if (lastFieldSet < INDEX_SUBSCRIPTION_IDS) {
        subscriptionIds(b -> { });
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

    public Builder correlation(Consumer<MqttBinaryFW.Builder> mutator) {
      if (lastFieldSet < INDEX_RESPONSE_TOPIC) {
        responseTopic((String) null);
      }
      assert lastFieldSet == INDEX_CORRELATION - 1;
      MqttBinaryFW.Builder correlationRW = this.correlationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(correlationRW);
      limit(correlationRW.build().limit());
      lastFieldSet = INDEX_CORRELATION;
      return this;
    }

    public Builder correlation(MqttBinaryFW field) {
      if (lastFieldSet < INDEX_RESPONSE_TOPIC) {
        responseTopic((String) null);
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
    public Builder set(MqttSubscribeDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribeDataExFW build() {
      if (lastFieldSet < INDEX_PROPERTIES) {
        properties(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
