// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaConfigFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaPartitionFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCreateTopicFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_PARTITION_COUNT = 0;

  private static final int FIELD_SIZE_PARTITION_COUNT = 4;

  public static final int FIELD_OFFSET_REPLICAS = FIELD_OFFSET_PARTITION_COUNT + FIELD_SIZE_PARTITION_COUNT;

  private static final int FIELD_SIZE_REPLICAS = 2;

  public static final int FIELD_OFFSET_ASSIGNMENTS = FIELD_OFFSET_REPLICAS + FIELD_SIZE_REPLICAS;

  public static final int FIELD_OFFSET_CONFIGS = 0;

  private final String16FW nameRO = new String16FW();

  private final Array32FW<KafkaPartitionFW> assignmentsRO = new Array32FW<KafkaPartitionFW>(new KafkaPartitionFW());

  private final Array32FW<KafkaConfigFW> configsRO = new Array32FW<KafkaConfigFW>(new KafkaConfigFW());

  public String16FW name() {
    return nameRO;
  }

  public int partitionCount() {
    return buffer().getInt(nameRO.limit() + FIELD_OFFSET_PARTITION_COUNT);
  }

  public short replicas() {
    return buffer().getShort(nameRO.limit() + FIELD_OFFSET_REPLICAS);
  }

  public Array32FW<KafkaPartitionFW> assignments() {
    return assignmentsRO;
  }

  public Array32FW<KafkaConfigFW> configs() {
    return configsRO;
  }

  @Override
  public KafkaCreateTopicFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameRO.wrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit);
    assignmentsRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit);
    configsRO.wrap(buffer, assignmentsRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCreateTopicFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (null == assignmentsRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit)) {
      return null;
    }
    if (null == configsRO.tryWrap(buffer, assignmentsRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit)) {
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
    return String.format("KAFKA_CREATE_TOPIC [name=%s, partitionCount=%d, replicas=%d, assignments=%s, configs=%s]", nameRO.asString(), partitionCount(), replicas(), assignments(), configs());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCreateTopicFW> {
    private static final int INDEX_NAME = 0;

    private static final int INDEX_PARTITION_COUNT = 1;

    private static final int INDEX_REPLICAS = 2;

    private static final int INDEX_ASSIGNMENTS = 3;

    private static final int INDEX_CONFIGS = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder nameRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW> assignmentsRW = new Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW>(new KafkaPartitionFW.Builder(), new KafkaPartitionFW());

    private final Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = new Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>(new KafkaConfigFW.Builder(), new KafkaConfigFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCreateTopicFW());
    }

    private String16FW.Builder name() {
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(String value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(String16FW value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder partitionCount(int value) {
      assert lastFieldSet == INDEX_PARTITION_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PARTITION_COUNT;
      limit(newLimit);
      return this;
    }

    public Builder replicas(short value) {
      assert lastFieldSet == INDEX_REPLICAS - 1;
      int newLimit = limit() + FIELD_SIZE_REPLICAS;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_REPLICAS;
      limit(newLimit);
      return this;
    }

    public Builder assignments(
        Consumer<Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW>> mutator) {
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      Array32FW.Builder<KafkaPartitionFW.Builder, KafkaPartitionFW> assignmentsRW = this.assignmentsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(assignmentsRW);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignments(Array32FW<KafkaPartitionFW> field) {
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignmentsItem(Consumer<KafkaPartitionFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_ASSIGNMENTS - 1;
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignmentsRW.wrap(buffer(), limit(), maxLimit());
      }
      assignmentsRW.item(mutator);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder configs(
        Consumer<Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>> mutator) {
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignments(b -> { });
      }
      assert lastFieldSet == INDEX_CONFIGS - 1;
      Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = this.configsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(configsRW);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configs(Array32FW<KafkaConfigFW> field) {
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignments(b -> { });
      }
      assert lastFieldSet == INDEX_CONFIGS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configsItem(Consumer<KafkaConfigFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignments(b -> { });
      }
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
    public Builder set(KafkaCreateTopicFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCreateTopicFW build() {
      if (lastFieldSet < INDEX_CONFIGS) {
        configs(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
