// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.describe_cluster;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.VarStringFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ClusterBrokerFW extends Flyweight {
  public static final int FIELD_OFFSET_BROKER_ID = 0;

  private static final int FIELD_SIZE_BROKER_ID = 4;

  public static final int FIELD_OFFSET_HOST = FIELD_OFFSET_BROKER_ID + FIELD_SIZE_BROKER_ID;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  public static final int FIELD_OFFSET_RACK = FIELD_OFFSET_PORT + FIELD_SIZE_PORT;

  public static final int FIELD_OFFSET_TAGGED_FIELDS = 0;

  private final VarStringFW hostRO = new VarStringFW();

  private final VarStringFW rackRO = new VarStringFW();

  private final Varuint32FW taggedFieldsRO = new Varuint32FW();

  public int brokerId() {
    return buffer().getInt(offset() + FIELD_OFFSET_BROKER_ID, ByteOrder.BIG_ENDIAN);
  }

  public VarStringFW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT, ByteOrder.BIG_ENDIAN);
  }

  public VarStringFW rack() {
    return rackRO;
  }

  public int taggedFields() {
    return taggedFieldsRO.value();
  }

  @Override
  public ClusterBrokerFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    hostRO.wrap(buffer, offset + FIELD_OFFSET_HOST, maxLimit);
    rackRO.wrap(buffer, hostRO.limit() + FIELD_OFFSET_RACK, maxLimit);
    taggedFieldsRO.wrap(buffer, rackRO.limit() + FIELD_OFFSET_TAGGED_FIELDS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ClusterBrokerFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, offset + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (null == rackRO.tryWrap(buffer, hostRO.limit() + FIELD_OFFSET_RACK, maxLimit)) {
      return null;
    }
    if (null == taggedFieldsRO.tryWrap(buffer, rackRO.limit() + FIELD_OFFSET_TAGGED_FIELDS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return taggedFieldsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("CLUSTER_BROKER [brokerId=%d, host=%s, port=%d, rack=%s, taggedFields=%s]", brokerId(), hostRO.asString(), port(), rackRO.asString(), taggedFields());
  }

  public static final class Builder extends Flyweight.Builder<ClusterBrokerFW> {
    private static final int INDEX_BROKER_ID = 0;

    private static final int INDEX_HOST = 1;

    private static final int INDEX_PORT = 2;

    private static final int INDEX_RACK = 3;

    private static final int INDEX_TAGGED_FIELDS = 4;

    private static final int FIELD_COUNT = 5;

    private final VarStringFW.Builder hostRW = new VarStringFW.Builder();

    private final VarStringFW.Builder rackRW = new VarStringFW.Builder();

    private final Varuint32FW.Builder taggedFieldsRW = new Varuint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ClusterBrokerFW());
    }

    public Builder brokerId(int value) {
      assert lastFieldSet == INDEX_BROKER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_BROKER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_BROKER_ID;
      limit(newLimit);
      return this;
    }

    private VarStringFW.Builder host() {
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      VarStringFW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(VarStringFW value) {
      VarStringFW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      VarStringFW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PORT;
      limit(newLimit);
      return this;
    }

    private VarStringFW.Builder rack() {
      assert lastFieldSet == INDEX_RACK - 1;
      return rackRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder rack(String value) {
      VarStringFW.Builder rackRW = rack();
      rackRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
      return this;
    }

    public Builder rack(VarStringFW value) {
      VarStringFW.Builder rackRW = rack();
      rackRW.set(value);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
      return this;
    }

    public Builder rack(DirectBuffer buffer, int offset, int length) {
      VarStringFW.Builder rackRW = rack();
      rackRW.set(buffer, offset, length);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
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
    public Builder set(ClusterBrokerFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ClusterBrokerFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
