// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaAckMode;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaAckModeFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaCapabilities;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaCapabilitiesFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaConfigFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaDeltaType;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaDeltaTypeFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluation;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaEvaluationFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaFilterFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaIsolation;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaIsolationFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_CAPABILITIES = 0;

  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_CONSUMER_ID = 0;

  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_PARTITIONS = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  public static final int FIELD_OFFSET_FILTERS = 0;

  public static final int FIELD_OFFSET_EVALUATION = 0;

  public static final int FIELD_OFFSET_ISOLATION = 0;

  public static final int FIELD_OFFSET_DELTA_TYPE = 0;

  public static final int FIELD_OFFSET_ACK_MODE = 0;

  public static final int FIELD_OFFSET_CONFIGS = 0;

  private KafkaCapabilitiesFW capabilitiesRO = new KafkaCapabilitiesFW();

  private final String16FW topicRO = new String16FW();

  private String16FW groupIdRO = new String16FW();

  private String16FW consumerIdRO = new String16FW();

  private final Array32FW<KafkaOffsetFW> partitionsRO = new Array32FW<KafkaOffsetFW>(new KafkaOffsetFW());

  private final Array32FW<KafkaFilterFW> filtersRO = new Array32FW<KafkaFilterFW>(new KafkaFilterFW());

  private KafkaEvaluationFW evaluationRO = new KafkaEvaluationFW();

  private KafkaIsolationFW isolationRO = new KafkaIsolationFW();

  private KafkaDeltaTypeFW deltaTypeRO = new KafkaDeltaTypeFW();

  private KafkaAckModeFW ackModeRO = new KafkaAckModeFW();

  private final Array32FW<KafkaConfigFW> configsRO = new Array32FW<KafkaConfigFW>(new KafkaConfigFW());

  public KafkaCapabilitiesFW capabilities() {
    return capabilitiesRO;
  }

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

  public Array32FW<KafkaOffsetFW> partitions() {
    return partitionsRO;
  }

  public Array32FW<KafkaFilterFW> filters() {
    return filtersRO;
  }

  public KafkaEvaluationFW evaluation() {
    return evaluationRO;
  }

  public KafkaIsolationFW isolation() {
    return isolationRO;
  }

  public KafkaDeltaTypeFW deltaType() {
    return deltaTypeRO;
  }

  public KafkaAckModeFW ackMode() {
    return ackModeRO;
  }

  public Array32FW<KafkaConfigFW> configs() {
    return configsRO;
  }

  @Override
  public KafkaMergedBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    capabilitiesRO.wrap(buffer, offset + FIELD_OFFSET_CAPABILITIES, maxLimit);
    topicRO.wrap(buffer, capabilitiesRO.limit() + FIELD_OFFSET_TOPIC, maxLimit);
    groupIdRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_GROUP_ID, maxLimit);
    consumerIdRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit);
    partitionsRO.wrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit);
    filtersRO.wrap(buffer, partitionsRO.limit() + FIELD_OFFSET_FILTERS, maxLimit);
    evaluationRO.wrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit);
    isolationRO.wrap(buffer, evaluationRO.limit() + FIELD_OFFSET_ISOLATION, maxLimit);
    deltaTypeRO.wrap(buffer, isolationRO.limit() + FIELD_OFFSET_DELTA_TYPE, maxLimit);
    ackModeRO.wrap(buffer, deltaTypeRO.limit() + FIELD_OFFSET_ACK_MODE, maxLimit);
    configsRO.wrap(buffer, ackModeRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMergedBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == capabilitiesRO.tryWrap(buffer, offset + FIELD_OFFSET_CAPABILITIES, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, capabilitiesRO.limit() + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == consumerIdRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_CONSUMER_ID, maxLimit)) {
      return null;
    }
    if (null == partitionsRO.tryWrap(buffer, consumerIdRO.limit() + FIELD_OFFSET_PARTITIONS, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, partitionsRO.limit() + FIELD_OFFSET_FILTERS, maxLimit)) {
      return null;
    }
    if (null == evaluationRO.tryWrap(buffer, filtersRO.limit() + FIELD_OFFSET_EVALUATION, maxLimit)) {
      return null;
    }
    if (null == isolationRO.tryWrap(buffer, evaluationRO.limit() + FIELD_OFFSET_ISOLATION, maxLimit)) {
      return null;
    }
    if (null == deltaTypeRO.tryWrap(buffer, isolationRO.limit() + FIELD_OFFSET_DELTA_TYPE, maxLimit)) {
      return null;
    }
    if (null == ackModeRO.tryWrap(buffer, deltaTypeRO.limit() + FIELD_OFFSET_ACK_MODE, maxLimit)) {
      return null;
    }
    if (null == configsRO.tryWrap(buffer, ackModeRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit)) {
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
    return String.format("KAFKA_MERGED_BEGIN_EX [capabilities=%s, topic=%s, groupId=%s, consumerId=%s, timeout=%d, partitions=%s, filters=%s, evaluation=%s, isolation=%s, deltaType=%s, ackMode=%s, configs=%s]", capabilities(), topicRO.asString(), groupIdRO.asString(), consumerIdRO.asString(), timeout(), partitions(), filters(), evaluation(), isolation(), deltaType(), ackMode(), configs());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedBeginExFW> {
    private static final int INDEX_CAPABILITIES = 0;

    public static final KafkaCapabilities DEFAULT_CAPABILITIES = KafkaCapabilities.PRODUCE_AND_FETCH;

    private static final int INDEX_TOPIC = 1;

    private static final int INDEX_GROUP_ID = 2;

    public static final String DEFAULT_GROUP_ID = null;

    private static final int INDEX_CONSUMER_ID = 3;

    public static final String DEFAULT_CONSUMER_ID = null;

    private static final int INDEX_TIMEOUT = 4;

    public static final int DEFAULT_TIMEOUT = 0;

    private static final int INDEX_PARTITIONS = 5;

    private static final int INDEX_FILTERS = 6;

    private static final int INDEX_EVALUATION = 7;

    public static final KafkaEvaluation DEFAULT_EVALUATION = KafkaEvaluation.LAZY;

    private static final int INDEX_ISOLATION = 8;

    public static final KafkaIsolation DEFAULT_ISOLATION = KafkaIsolation.READ_COMMITTED;

    private static final int INDEX_DELTA_TYPE = 9;

    public static final KafkaDeltaType DEFAULT_DELTA_TYPE = KafkaDeltaType.NONE;

    private static final int INDEX_ACK_MODE = 10;

    public static final KafkaAckMode DEFAULT_ACK_MODE = KafkaAckMode.IN_SYNC_REPLICAS;

    private static final int INDEX_CONFIGS = 11;

    private static final int FIELD_COUNT = 12;

    private final KafkaCapabilitiesFW.Builder capabilitiesRW = new KafkaCapabilitiesFW.Builder();

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final String16FW.Builder groupIdRW = new String16FW.Builder();

    private final String16FW.Builder consumerIdRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW> partitionsRW = new Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW>(new KafkaOffsetFW.Builder(), new KafkaOffsetFW());

    private final Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = new Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>(new KafkaFilterFW.Builder(), new KafkaFilterFW());

    private final KafkaEvaluationFW.Builder evaluationRW = new KafkaEvaluationFW.Builder();

    private final KafkaIsolationFW.Builder isolationRW = new KafkaIsolationFW.Builder();

    private final KafkaDeltaTypeFW.Builder deltaTypeRW = new KafkaDeltaTypeFW.Builder();

    private final KafkaAckModeFW.Builder ackModeRW = new KafkaAckModeFW.Builder();

    private final Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = new Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>(new KafkaConfigFW.Builder(), new KafkaConfigFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMergedBeginExFW());
    }

    public Builder capabilities(Consumer<KafkaCapabilitiesFW.Builder> mutator) {
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      KafkaCapabilitiesFW.Builder capabilitiesRW = this.capabilitiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(capabilitiesRW);
      limit(capabilitiesRW.build().limit());
      lastFieldSet = INDEX_CAPABILITIES;
      return this;
    }

    public Builder capabilities(KafkaCapabilitiesFW field) {
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CAPABILITIES;
      return this;
    }

    private String16FW.Builder topic() {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(b -> b.set(DEFAULT_CAPABILITIES));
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

    public Builder partitions(
        Consumer<Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW>> mutator) {
      if (lastFieldSet < INDEX_TIMEOUT) {
        timeout(DEFAULT_TIMEOUT);
      }
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW> partitionsRW = this.partitionsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionsRW);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitions(Array32FW<KafkaOffsetFW> field) {
      if (lastFieldSet < INDEX_TIMEOUT) {
        timeout(DEFAULT_TIMEOUT);
      }
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder partitionsItem(Consumer<KafkaOffsetFW.Builder> mutator) {
      if (lastFieldSet < INDEX_TIMEOUT) {
        timeout(DEFAULT_TIMEOUT);
      }
      assert lastFieldSet >= INDEX_PARTITIONS - 1;
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitionsRW.wrap(buffer(), limit(), maxLimit());
      }
      partitionsRW.item(mutator);
      limit(partitionsRW.build().limit());
      lastFieldSet = INDEX_PARTITIONS;
      return this;
    }

    public Builder filters(
        Consumer<Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<KafkaFilterFW> field) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filtersItem(Consumer<KafkaFilterFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITIONS) {
        partitions(b -> { });
      }
      assert lastFieldSet >= INDEX_FILTERS - 1;
      if (lastFieldSet < INDEX_FILTERS) {
        filtersRW.wrap(buffer(), limit(), maxLimit());
      }
      filtersRW.item(mutator);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder evaluation(Consumer<KafkaEvaluationFW.Builder> mutator) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_EVALUATION - 1;
      KafkaEvaluationFW.Builder evaluationRW = this.evaluationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(evaluationRW);
      limit(evaluationRW.build().limit());
      lastFieldSet = INDEX_EVALUATION;
      return this;
    }

    public Builder evaluation(KafkaEvaluationFW field) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_EVALUATION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_EVALUATION;
      return this;
    }

    public Builder isolation(Consumer<KafkaIsolationFW.Builder> mutator) {
      if (lastFieldSet < INDEX_EVALUATION) {
        evaluation(b -> b.set(DEFAULT_EVALUATION));
      }
      assert lastFieldSet == INDEX_ISOLATION - 1;
      KafkaIsolationFW.Builder isolationRW = this.isolationRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(isolationRW);
      limit(isolationRW.build().limit());
      lastFieldSet = INDEX_ISOLATION;
      return this;
    }

    public Builder isolation(KafkaIsolationFW field) {
      if (lastFieldSet < INDEX_EVALUATION) {
        evaluation(b -> b.set(DEFAULT_EVALUATION));
      }
      assert lastFieldSet == INDEX_ISOLATION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ISOLATION;
      return this;
    }

    public Builder deltaType(Consumer<KafkaDeltaTypeFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ISOLATION) {
        isolation(b -> b.set(DEFAULT_ISOLATION));
      }
      assert lastFieldSet == INDEX_DELTA_TYPE - 1;
      KafkaDeltaTypeFW.Builder deltaTypeRW = this.deltaTypeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(deltaTypeRW);
      limit(deltaTypeRW.build().limit());
      lastFieldSet = INDEX_DELTA_TYPE;
      return this;
    }

    public Builder deltaType(KafkaDeltaTypeFW field) {
      if (lastFieldSet < INDEX_ISOLATION) {
        isolation(b -> b.set(DEFAULT_ISOLATION));
      }
      assert lastFieldSet == INDEX_DELTA_TYPE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_DELTA_TYPE;
      return this;
    }

    public Builder ackMode(Consumer<KafkaAckModeFW.Builder> mutator) {
      if (lastFieldSet < INDEX_DELTA_TYPE) {
        deltaType(b -> b.set(DEFAULT_DELTA_TYPE));
      }
      assert lastFieldSet == INDEX_ACK_MODE - 1;
      KafkaAckModeFW.Builder ackModeRW = this.ackModeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(ackModeRW);
      limit(ackModeRW.build().limit());
      lastFieldSet = INDEX_ACK_MODE;
      return this;
    }

    public Builder ackMode(KafkaAckModeFW field) {
      if (lastFieldSet < INDEX_DELTA_TYPE) {
        deltaType(b -> b.set(DEFAULT_DELTA_TYPE));
      }
      assert lastFieldSet == INDEX_ACK_MODE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ACK_MODE;
      return this;
    }

    public Builder configs(
        Consumer<Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>> mutator) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(b -> b.set(DEFAULT_ACK_MODE));
      }
      assert lastFieldSet == INDEX_CONFIGS - 1;
      Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = this.configsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(configsRW);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configs(Array32FW<KafkaConfigFW> field) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(b -> b.set(DEFAULT_ACK_MODE));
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
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(b -> b.set(DEFAULT_ACK_MODE));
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
    public Builder set(KafkaMergedBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMergedBeginExFW build() {
      if (lastFieldSet < INDEX_CONFIGS) {
        configs(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
