// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMetaBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  private final String16FW topicRO = new String16FW();

  public String16FW topic() {
    return topicRO;
  }

  @Override
  public KafkaMetaBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMetaBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return topicRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_META_BEGIN_EX [topic=%s]", topicRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMetaBeginExFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int FIELD_COUNT = 1;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMetaBeginExFW());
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
    public Builder set(KafkaMetaBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMetaBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
