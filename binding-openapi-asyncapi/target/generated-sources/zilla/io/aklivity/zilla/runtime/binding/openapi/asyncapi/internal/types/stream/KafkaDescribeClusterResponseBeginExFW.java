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

public final class KafkaDescribeClusterResponseBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_THROTTLE = 0;

  private static final int FIELD_SIZE_THROTTLE = 4;

  public static final int FIELD_OFFSET_ERROR = FIELD_OFFSET_THROTTLE + FIELD_SIZE_THROTTLE;

  private static final int FIELD_SIZE_ERROR = 2;

  public static final int FIELD_OFFSET_MESSAGE = FIELD_OFFSET_ERROR + FIELD_SIZE_ERROR;

  public static final int FIELD_OFFSET_CLUSTER_ID = 0;

  public static final int FIELD_OFFSET_CONTROLLER_ID = 0;

  private static final int FIELD_SIZE_CONTROLLER_ID = 4;

  public static final int FIELD_OFFSET_BROKERS = FIELD_OFFSET_CONTROLLER_ID + FIELD_SIZE_CONTROLLER_ID;

  public static final int FIELD_OFFSET_AUTHORIZED_OPERATIONS = 0;

  private static final int FIELD_SIZE_AUTHORIZED_OPERATIONS = 4;

  private String16FW messageRO = new String16FW();

  private String16FW clusterIdRO = new String16FW();

  private final Array32FW<KafkaClusterBrokerFW> brokersRO = new Array32FW<KafkaClusterBrokerFW>(new KafkaClusterBrokerFW());

  public int throttle() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE);
  }

  public short error() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR);
  }

  public String16FW message() {
    return messageRO;
  }

  public String16FW clusterId() {
    return clusterIdRO;
  }

  public int controllerId() {
    return buffer().getInt(clusterIdRO.limit() + FIELD_OFFSET_CONTROLLER_ID);
  }

  public Array32FW<KafkaClusterBrokerFW> brokers() {
    return brokersRO;
  }

  public int authorizedOperations() {
    return buffer().getInt(brokersRO.limit() + FIELD_OFFSET_AUTHORIZED_OPERATIONS);
  }

  @Override
  public KafkaDescribeClusterResponseBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    messageRO.wrap(buffer, offset + FIELD_OFFSET_MESSAGE, maxLimit);
    clusterIdRO.wrap(buffer, messageRO.limit() + FIELD_OFFSET_CLUSTER_ID, maxLimit);
    brokersRO.wrap(buffer, clusterIdRO.limit() + FIELD_OFFSET_BROKERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDescribeClusterResponseBeginExFW tryWrap(DirectBuffer buffer, int offset,
      int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == messageRO.tryWrap(buffer, offset + FIELD_OFFSET_MESSAGE, maxLimit)) {
      return null;
    }
    if (null == clusterIdRO.tryWrap(buffer, messageRO.limit() + FIELD_OFFSET_CLUSTER_ID, maxLimit)) {
      return null;
    }
    if (null == brokersRO.tryWrap(buffer, clusterIdRO.limit() + FIELD_OFFSET_BROKERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return brokersRO.limit() + FIELD_OFFSET_AUTHORIZED_OPERATIONS + FIELD_SIZE_AUTHORIZED_OPERATIONS;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_DESCRIBE_CLUSTER_RESPONSE_BEGIN_EX [throttle=%d, error=%d, message=%s, clusterId=%s, controllerId=%d, brokers=%s, authorizedOperations=%d]", throttle(), error(), messageRO.asString(), clusterIdRO.asString(), controllerId(), brokers(), authorizedOperations());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDescribeClusterResponseBeginExFW> {
    private static final int INDEX_THROTTLE = 0;

    private static final int INDEX_ERROR = 1;

    private static final int INDEX_MESSAGE = 2;

    public static final String DEFAULT_MESSAGE = null;

    private static final int INDEX_CLUSTER_ID = 3;

    public static final String DEFAULT_CLUSTER_ID = null;

    private static final int INDEX_CONTROLLER_ID = 4;

    private static final int INDEX_BROKERS = 5;

    private static final int INDEX_AUTHORIZED_OPERATIONS = 6;

    private static final int FIELD_COUNT = 7;

    private final String16FW.Builder messageRW = new String16FW.Builder();

    private final String16FW.Builder clusterIdRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaClusterBrokerFW.Builder, KafkaClusterBrokerFW> brokersRW = new Array32FW.Builder<KafkaClusterBrokerFW.Builder, KafkaClusterBrokerFW>(new KafkaClusterBrokerFW.Builder(), new KafkaClusterBrokerFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDescribeClusterResponseBeginExFW());
    }

    public Builder throttle(int value) {
      assert lastFieldSet == INDEX_THROTTLE - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_THROTTLE;
      limit(newLimit);
      return this;
    }

    public Builder error(short value) {
      assert lastFieldSet == INDEX_ERROR - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_ERROR;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder message() {
      assert lastFieldSet == INDEX_MESSAGE - 1;
      return messageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder message(String value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(String16FW value) {
      String16FW.Builder messageRW = message();
      messageRW.set(value);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder messageRW = message();
      messageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    private String16FW.Builder clusterId() {
      if (lastFieldSet < INDEX_MESSAGE) {
        message((String) null);
      }
      assert lastFieldSet == INDEX_CLUSTER_ID - 1;
      return clusterIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clusterId(String value) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(String16FW value) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder controllerId(int value) {
      if (lastFieldSet < INDEX_CLUSTER_ID) {
        clusterId((String) null);
      }
      assert lastFieldSet == INDEX_CONTROLLER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CONTROLLER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_CONTROLLER_ID;
      limit(newLimit);
      return this;
    }

    public Builder brokers(
        Consumer<Array32FW.Builder<KafkaClusterBrokerFW.Builder, KafkaClusterBrokerFW>> mutator) {
      assert lastFieldSet == INDEX_BROKERS - 1;
      Array32FW.Builder<KafkaClusterBrokerFW.Builder, KafkaClusterBrokerFW> brokersRW = this.brokersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(brokersRW);
      limit(brokersRW.build().limit());
      lastFieldSet = INDEX_BROKERS;
      return this;
    }

    public Builder brokers(Array32FW<KafkaClusterBrokerFW> field) {
      assert lastFieldSet == INDEX_BROKERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_BROKERS;
      return this;
    }

    public Builder brokersItem(Consumer<KafkaClusterBrokerFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_BROKERS - 1;
      if (lastFieldSet < INDEX_BROKERS) {
        brokersRW.wrap(buffer(), limit(), maxLimit());
      }
      brokersRW.item(mutator);
      limit(brokersRW.build().limit());
      lastFieldSet = INDEX_BROKERS;
      return this;
    }

    public Builder authorizedOperations(int value) {
      if (lastFieldSet < INDEX_BROKERS) {
        brokers(b -> { });
      }
      assert lastFieldSet == INDEX_AUTHORIZED_OPERATIONS - 1;
      int newLimit = limit() + FIELD_SIZE_AUTHORIZED_OPERATIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_AUTHORIZED_OPERATIONS;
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
    public Builder set(KafkaDescribeClusterResponseBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDescribeClusterResponseBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
