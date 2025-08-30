// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaConfigFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDescribeDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_CONFIGS = 0;

  private final Array32FW<KafkaConfigFW> configsRO = new Array32FW<KafkaConfigFW>(new KafkaConfigFW());

  public Array32FW<KafkaConfigFW> configs() {
    return configsRO;
  }

  @Override
  public KafkaDescribeDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    configsRO.wrap(buffer, offset + FIELD_OFFSET_CONFIGS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDescribeDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == configsRO.tryWrap(buffer, offset + FIELD_OFFSET_CONFIGS, maxLimit)) {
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
    return String.format("KAFKA_DESCRIBE_DATA_EX [configs=%s]", configs());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDescribeDataExFW> {
    private static final int INDEX_CONFIGS = 0;

    private static final int FIELD_COUNT = 1;

    private final Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = new Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>(new KafkaConfigFW.Builder(), new KafkaConfigFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDescribeDataExFW());
    }

    public Builder configs(
        Consumer<Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>> mutator) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = this.configsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(configsRW);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configs(Array32FW<KafkaConfigFW> field) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configsItem(Consumer<KafkaConfigFW.Builder> mutator) {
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
    public Builder set(KafkaDescribeDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDescribeDataExFW build() {
      if (lastFieldSet < INDEX_CONFIGS) {
        configs(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
