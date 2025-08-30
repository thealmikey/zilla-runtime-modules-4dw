// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaResponseBeginExFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_CREATE_TOPICS = 19;

  public static final int FIELD_OFFSET_CREATE_TOPICS = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_DELETE_TOPICS = 20;

  public static final int FIELD_OFFSET_DELETE_TOPICS = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_ALTER_CONFIGS = 33;

  public static final int FIELD_OFFSET_ALTER_CONFIGS = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_DESCRIBE_CLUSTER = 60;

  public static final int FIELD_OFFSET_DESCRIBE_CLUSTER = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaCreateTopicsResponseBeginExFW createTopicsRO;

  private KafkaDeleteTopicsResponseBeginExFW deleteTopicsRO;

  private KafkaAlterConfigsResponseBeginExFW alterConfigsRO;

  private KafkaDescribeClusterResponseBeginExFW describeClusterRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public KafkaCreateTopicsResponseBeginExFW createTopics() {
    if (createTopicsRO == null) {
      createTopicsRO = new KafkaCreateTopicsResponseBeginExFW();
    }
    return createTopicsRO;
  }

  public KafkaDeleteTopicsResponseBeginExFW deleteTopics() {
    if (deleteTopicsRO == null) {
      deleteTopicsRO = new KafkaDeleteTopicsResponseBeginExFW();
    }
    return deleteTopicsRO;
  }

  public KafkaAlterConfigsResponseBeginExFW alterConfigs() {
    if (alterConfigsRO == null) {
      alterConfigsRO = new KafkaAlterConfigsResponseBeginExFW();
    }
    return alterConfigsRO;
  }

  public KafkaDescribeClusterResponseBeginExFW describeCluster() {
    if (describeClusterRO == null) {
      describeClusterRO = new KafkaDescribeClusterResponseBeginExFW();
    }
    return describeClusterRO;
  }

  @Override
  public KafkaResponseBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_CREATE_TOPICS: {
        if (createTopics().tryWrap(buffer, offset + FIELD_OFFSET_CREATE_TOPICS, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_DELETE_TOPICS: {
        if (deleteTopics().tryWrap(buffer, offset + FIELD_OFFSET_DELETE_TOPICS, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_ALTER_CONFIGS: {
        if (alterConfigs().tryWrap(buffer, offset + FIELD_OFFSET_ALTER_CONFIGS, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_DESCRIBE_CLUSTER: {
        if (describeCluster().tryWrap(buffer, offset + FIELD_OFFSET_DESCRIBE_CLUSTER, maxLimit) == null) {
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
  public KafkaResponseBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_CREATE_TOPICS: {
        createTopics().wrap(buffer, offset + FIELD_OFFSET_CREATE_TOPICS, maxLimit);
        break;
      }
      case KIND_DELETE_TOPICS: {
        deleteTopics().wrap(buffer, offset + FIELD_OFFSET_DELETE_TOPICS, maxLimit);
        break;
      }
      case KIND_ALTER_CONFIGS: {
        alterConfigs().wrap(buffer, offset + FIELD_OFFSET_ALTER_CONFIGS, maxLimit);
        break;
      }
      case KIND_DESCRIBE_CLUSTER: {
        describeCluster().wrap(buffer, offset + FIELD_OFFSET_DESCRIBE_CLUSTER, maxLimit);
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
      case KIND_CREATE_TOPICS: {
        return createTopics().limit();
      }
      case KIND_DELETE_TOPICS: {
        return deleteTopics().limit();
      }
      case KIND_ALTER_CONFIGS: {
        return alterConfigs().limit();
      }
      case KIND_DESCRIBE_CLUSTER: {
        return describeCluster().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_CREATE_TOPICS: {
        return String.format("KAFKA_RESPONSE_BEGIN_EX [createTopics=%s]", createTopics());
      }
      case KIND_DELETE_TOPICS: {
        return String.format("KAFKA_RESPONSE_BEGIN_EX [deleteTopics=%s]", deleteTopics());
      }
      case KIND_ALTER_CONFIGS: {
        return String.format("KAFKA_RESPONSE_BEGIN_EX [alterConfigs=%s]", alterConfigs());
      }
      case KIND_DESCRIBE_CLUSTER: {
        return String.format("KAFKA_RESPONSE_BEGIN_EX [describeCluster=%s]", describeCluster());
      }
      default: {
        return String.format("KAFKA_RESPONSE_BEGIN_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaResponseBeginExFW> {
    private KafkaCreateTopicsResponseBeginExFW.Builder createTopicsRW;

    private KafkaDeleteTopicsResponseBeginExFW.Builder deleteTopicsRW;

    private KafkaAlterConfigsResponseBeginExFW.Builder alterConfigsRW;

    private KafkaDescribeClusterResponseBeginExFW.Builder describeClusterRW;

    public Builder() {
      super(new KafkaResponseBeginExFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaCreateTopicsResponseBeginExFW.Builder createTopics() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (createTopicsRW == null) {
        createTopicsRW = new KafkaCreateTopicsResponseBeginExFW.Builder();
      }
      return createTopicsRW.wrap(buffer(), offset() + FIELD_OFFSET_CREATE_TOPICS, newLimit);
    }

    public Builder createTopics(Consumer<KafkaCreateTopicsResponseBeginExFW.Builder> mutator) {
      kind(KIND_CREATE_TOPICS);
      KafkaCreateTopicsResponseBeginExFW.Builder createTopics = createTopics();
      mutator.accept(createTopics);
      limit(createTopics.build().limit());
      return this;
    }

    public Builder createTopics(KafkaCreateTopicsResponseBeginExFW field) {
      kind(KIND_CREATE_TOPICS);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaDeleteTopicsResponseBeginExFW.Builder deleteTopics() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (deleteTopicsRW == null) {
        deleteTopicsRW = new KafkaDeleteTopicsResponseBeginExFW.Builder();
      }
      return deleteTopicsRW.wrap(buffer(), offset() + FIELD_OFFSET_DELETE_TOPICS, newLimit);
    }

    public Builder deleteTopics(Consumer<KafkaDeleteTopicsResponseBeginExFW.Builder> mutator) {
      kind(KIND_DELETE_TOPICS);
      KafkaDeleteTopicsResponseBeginExFW.Builder deleteTopics = deleteTopics();
      mutator.accept(deleteTopics);
      limit(deleteTopics.build().limit());
      return this;
    }

    public Builder deleteTopics(KafkaDeleteTopicsResponseBeginExFW field) {
      kind(KIND_DELETE_TOPICS);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaAlterConfigsResponseBeginExFW.Builder alterConfigs() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (alterConfigsRW == null) {
        alterConfigsRW = new KafkaAlterConfigsResponseBeginExFW.Builder();
      }
      return alterConfigsRW.wrap(buffer(), offset() + FIELD_OFFSET_ALTER_CONFIGS, newLimit);
    }

    public Builder alterConfigs(Consumer<KafkaAlterConfigsResponseBeginExFW.Builder> mutator) {
      kind(KIND_ALTER_CONFIGS);
      KafkaAlterConfigsResponseBeginExFW.Builder alterConfigs = alterConfigs();
      mutator.accept(alterConfigs);
      limit(alterConfigs.build().limit());
      return this;
    }

    public Builder alterConfigs(KafkaAlterConfigsResponseBeginExFW field) {
      kind(KIND_ALTER_CONFIGS);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaDescribeClusterResponseBeginExFW.Builder describeCluster() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (describeClusterRW == null) {
        describeClusterRW = new KafkaDescribeClusterResponseBeginExFW.Builder();
      }
      return describeClusterRW.wrap(buffer(), offset() + FIELD_OFFSET_DESCRIBE_CLUSTER, newLimit);
    }

    public Builder describeCluster(
        Consumer<KafkaDescribeClusterResponseBeginExFW.Builder> mutator) {
      kind(KIND_DESCRIBE_CLUSTER);
      KafkaDescribeClusterResponseBeginExFW.Builder describeCluster = describeCluster();
      mutator.accept(describeCluster);
      limit(describeCluster.build().limit());
      return this;
    }

    public Builder describeCluster(KafkaDescribeClusterResponseBeginExFW field) {
      kind(KIND_DESCRIBE_CLUSTER);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
