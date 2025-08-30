// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.describe_cluster;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.VarStringFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varuint32FW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varuint32nFW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class DescribeClusterResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_TAGGED_FIELDS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  public static final int FIELD_OFFSET_THROTTLE = 0;

  private static final int FIELD_SIZE_THROTTLE = 4;

  public static final int FIELD_OFFSET_ERROR = FIELD_OFFSET_THROTTLE + FIELD_SIZE_THROTTLE;

  private static final int FIELD_SIZE_ERROR = 2;

  public static final int FIELD_OFFSET_MESSAGE = FIELD_OFFSET_ERROR + FIELD_SIZE_ERROR;

  public static final int FIELD_OFFSET_CLUSTER_ID = 0;

  public static final int FIELD_OFFSET_CONTROLLER_ID = 0;

  private static final int FIELD_SIZE_CONTROLLER_ID = 4;

  public static final int FIELD_OFFSET_BROKER_COUNT = FIELD_OFFSET_CONTROLLER_ID + FIELD_SIZE_CONTROLLER_ID;

  private final Varuint32FW taggedFieldsRO = new Varuint32FW();

  private final VarStringFW messageRO = new VarStringFW();

  private final VarStringFW clusterIdRO = new VarStringFW();

  private final Varuint32nFW brokerCountRO = new Varuint32nFW();

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int taggedFields() {
    return taggedFieldsRO.value();
  }

  public int throttle() {
    return buffer().getInt(taggedFieldsRO.limit() + FIELD_OFFSET_THROTTLE, ByteOrder.BIG_ENDIAN);
  }

  public short error() {
    return buffer().getShort(taggedFieldsRO.limit() + FIELD_OFFSET_ERROR, ByteOrder.BIG_ENDIAN);
  }

  public VarStringFW message() {
    return messageRO;
  }

  public VarStringFW clusterId() {
    return clusterIdRO;
  }

  public int controllerId() {
    return buffer().getInt(clusterIdRO.limit() + FIELD_OFFSET_CONTROLLER_ID, ByteOrder.BIG_ENDIAN);
  }

  public int brokerCount() {
    return brokerCountRO.value();
  }

  @Override
  public DescribeClusterResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    taggedFieldsRO.wrap(buffer, offset + FIELD_OFFSET_TAGGED_FIELDS, maxLimit);
    messageRO.wrap(buffer, taggedFieldsRO.limit() + FIELD_OFFSET_MESSAGE, maxLimit);
    clusterIdRO.wrap(buffer, messageRO.limit() + FIELD_OFFSET_CLUSTER_ID, maxLimit);
    brokerCountRO.wrap(buffer, clusterIdRO.limit() + FIELD_OFFSET_BROKER_COUNT, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public DescribeClusterResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == taggedFieldsRO.tryWrap(buffer, offset + FIELD_OFFSET_TAGGED_FIELDS, maxLimit)) {
      return null;
    }
    if (null == messageRO.tryWrap(buffer, taggedFieldsRO.limit() + FIELD_OFFSET_MESSAGE, maxLimit)) {
      return null;
    }
    if (null == clusterIdRO.tryWrap(buffer, messageRO.limit() + FIELD_OFFSET_CLUSTER_ID, maxLimit)) {
      return null;
    }
    if (null == brokerCountRO.tryWrap(buffer, clusterIdRO.limit() + FIELD_OFFSET_BROKER_COUNT, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return brokerCountRO.limit();
  }

  @Override
  public String toString() {
    return String.format("DESCRIBE_CLUSTER_RESPONSE [correlationId=%d, taggedFields=%s, throttle=%d, error=%d, message=%s, clusterId=%s, controllerId=%d, brokerCount=%s]", correlationId(), taggedFields(), throttle(), error(), messageRO.asString(), clusterIdRO.asString(), controllerId(), brokerCount());
  }

  public static final class Builder extends Flyweight.Builder<DescribeClusterResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_TAGGED_FIELDS = 1;

    private static final int INDEX_THROTTLE = 2;

    private static final int INDEX_ERROR = 3;

    private static final int INDEX_MESSAGE = 4;

    private static final int INDEX_CLUSTER_ID = 5;

    private static final int INDEX_CONTROLLER_ID = 6;

    private static final int INDEX_BROKER_COUNT = 7;

    private static final int FIELD_COUNT = 8;

    private final Varuint32FW.Builder taggedFieldsRW = new Varuint32FW.Builder();

    private final VarStringFW.Builder messageRW = new VarStringFW.Builder();

    private final VarStringFW.Builder clusterIdRW = new VarStringFW.Builder();

    private final Varuint32nFW.Builder brokerCountRW = new Varuint32nFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new DescribeClusterResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder taggedFields(int value) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      Varuint32FW.Builder taggedFieldsRW = this.taggedFieldsRW.wrap(buffer(), limit(), maxLimit());
      taggedFieldsRW.set(value);
      limit(taggedFieldsRW.build().limit());
      lastFieldSet = INDEX_TAGGED_FIELDS;
      return this;
    }

    public Builder taggedFields(int value, int padding) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      Varuint32FW.Builder taggedFieldsRW = this.taggedFieldsRW.wrap(buffer(), limit(), maxLimit());
      taggedFieldsRW.set(value, padding);
      limit(taggedFieldsRW.build().limit());
      lastFieldSet = INDEX_TAGGED_FIELDS;
      return this;
    }

    public Builder taggedFields(Varuint32FW field) {
      assert lastFieldSet == INDEX_TAGGED_FIELDS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TAGGED_FIELDS;
      return this;
    }

    public Builder throttle(int value) {
      assert lastFieldSet == INDEX_THROTTLE - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE;
      limit(newLimit);
      return this;
    }

    public Builder error(short value) {
      assert lastFieldSet == INDEX_ERROR - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR;
      limit(newLimit);
      return this;
    }

    private VarStringFW.Builder message() {
      assert lastFieldSet == INDEX_MESSAGE - 1;
      return messageRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder message(String value) {
      VarStringFW.Builder messageRW = message();
      messageRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(VarStringFW value) {
      VarStringFW.Builder messageRW = message();
      messageRW.set(value);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    public Builder message(DirectBuffer buffer, int offset, int length) {
      VarStringFW.Builder messageRW = message();
      messageRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MESSAGE;
      limit(messageRW.build().limit());
      return this;
    }

    private VarStringFW.Builder clusterId() {
      assert lastFieldSet == INDEX_CLUSTER_ID - 1;
      return clusterIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder clusterId(String value) {
      VarStringFW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(VarStringFW value) {
      VarStringFW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(value);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder clusterId(DirectBuffer buffer, int offset, int length) {
      VarStringFW.Builder clusterIdRW = clusterId();
      clusterIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_CLUSTER_ID;
      limit(clusterIdRW.build().limit());
      return this;
    }

    public Builder controllerId(int value) {
      assert lastFieldSet == INDEX_CONTROLLER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CONTROLLER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CONTROLLER_ID;
      limit(newLimit);
      return this;
    }

    public Builder brokerCount(int value) {
      assert lastFieldSet == INDEX_BROKER_COUNT - 1;
      Varuint32nFW.Builder brokerCountRW = this.brokerCountRW.wrap(buffer(), limit(), maxLimit());
      brokerCountRW.set(value);
      limit(brokerCountRW.build().limit());
      lastFieldSet = INDEX_BROKER_COUNT;
      return this;
    }

    public Builder brokerCount(int value, int padding) {
      assert lastFieldSet == INDEX_BROKER_COUNT - 1;
      Varuint32nFW.Builder brokerCountRW = this.brokerCountRW.wrap(buffer(), limit(), maxLimit());
      brokerCountRW.set(value, padding);
      limit(brokerCountRW.build().limit());
      lastFieldSet = INDEX_BROKER_COUNT;
      return this;
    }

    public Builder brokerCount(Varuint32nFW field) {
      assert lastFieldSet == INDEX_BROKER_COUNT - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_BROKER_COUNT;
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
    public Builder set(DescribeClusterResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public DescribeClusterResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
