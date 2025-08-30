// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDescribeBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_CONFIGS = 0;

  private final String16FW topicRO = new String16FW();

  private final Array32FW<String16FW> configsRO = new Array32FW<String16FW>(new String16FW());

  public String16FW topic() {
    return topicRO;
  }

  public Array32FW<String16FW> configs() {
    return configsRO;
  }

  @Override
  public KafkaDescribeBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    configsRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDescribeBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == configsRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return configsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_DESCRIBE_BEGIN_EX [topic=%s, configs=%s]", topicRO.asString(), configs());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDescribeBeginExFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_CONFIGS = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final Array32FW.Builder<String16FW.Builder, String16FW> configsRW = new Array32FW.Builder<String16FW.Builder, String16FW>(new String16FW.Builder(), new String16FW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDescribeBeginExFW());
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

    public Builder configs(Consumer<Array32FW.Builder<String16FW.Builder, String16FW>> mutator) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      Array32FW.Builder<String16FW.Builder, String16FW> configsRW = this.configsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(configsRW);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configs(Array32FW<String16FW> field) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configsItem(Consumer<String16FW.Builder> mutator) {
      assert lastFieldSet >= INDEX_CONFIGS - 1;
      if (lastFieldSet < INDEX_CONFIGS) {
        configsRW.wrap(buffer(), limit(), maxLimit());
      }
      configsRW.item(mutator);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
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
    public Builder set(KafkaDescribeBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDescribeBeginExFW build() {
      if (lastFieldSet < INDEX_CONFIGS) {
        configs(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
