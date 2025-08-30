// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaBootstrapBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_CONSUMER_ID = 0;

  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  private final String16FW topicRO = new String16FW();

  private String16FW groupIdRO = new String16FW();

  private String16FW consumerIdRO = new String16FW();

  public String16FW topic() {
    return topicRO;
  }

  public String16FW groupId() {
    return groupIdRO;
  }

  public String16FW consumerId() {
    return consumerIdRO;
  }

  public int timeout() {
    return buffer().getInt(consumerIdRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  @Override
  public KafkaBootstrapBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    groupIdRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_GROUP_ID, maxLimit);
    consumerIdRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaBootstrapBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == consumerIdRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return consumerIdRO.limit() + FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_BOOTSTRAP_BEGIN_EX [topic=%s, groupId=%s, consumerId=%s, timeout=%d]", topicRO.asString(), groupIdRO.asString(), consumerIdRO.asString(), timeout());
  }

  public static final class Builder extends Flyweight.Builder<KafkaBootstrapBeginExFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_GROUP_ID = 1;

    public static final String DEFAULT_GROUP_ID = null;

    private static final int INDEX_CONSUMER_ID = 2;

    public static final String DEFAULT_CONSUMER_ID = null;

    private static final int INDEX_TIMEOUT = 3;

    public static final int DEFAULT_TIMEOUT = 0;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final String16FW.Builder groupIdRW = new String16FW.Builder();

    private final String16FW.Builder consumerIdRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaBootstrapBeginExFW());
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

    private String16FW.Builder groupId() {
      assert lastFieldSet == INDEX_GROUP_ID - 1;
      return groupIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupId(String value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(String16FW value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    private String16FW.Builder consumerId() {
      if (lastFieldSet < INDEX_GROUP_ID) {
        groupId((String) null);
      }
      assert lastFieldSet == INDEX_CONSUMER_ID - 1;
      return consumerIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder consumerId(String value) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
    }

    public Builder consumerId(String16FW value) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(value);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
    }

    public Builder consumerId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder consumerIdRW = consumerId();
      consumerIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CONSUMER_ID;
      limit(consumerIdRW.build().limit());
      return this;
    }

    public Builder timeout(int value) {
      if (lastFieldSet < INDEX_CONSUMER_ID) {
        consumerId((String) null);
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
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
    public Builder set(KafkaBootstrapBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaBootstrapBeginExFW build() {
      if (lastFieldSet < INDEX_TIMEOUT) {
        timeout(DEFAULT_TIMEOUT);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
