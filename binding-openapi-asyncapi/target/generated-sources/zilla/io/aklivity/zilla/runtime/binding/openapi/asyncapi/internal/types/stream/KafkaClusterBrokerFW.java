// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaClusterBrokerFW extends Flyweight {
  public static final int FIELD_OFFSET_BROKER_ID = 0;

  private static final int FIELD_SIZE_BROKER_ID = 4;

  public static final int FIELD_OFFSET_HOST = FIELD_OFFSET_BROKER_ID + FIELD_SIZE_BROKER_ID;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  public static final int FIELD_OFFSET_RACK = FIELD_OFFSET_PORT + FIELD_SIZE_PORT;

  private final String16FW hostRO = new String16FW();

  private String16FW rackRO = new String16FW();

  public int brokerId() {
    return buffer().getInt(offset() + FIELD_OFFSET_BROKER_ID);
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT);
  }

  public String16FW rack() {
    return rackRO;
  }

  @Override
  public KafkaClusterBrokerFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    hostRO.wrap(buffer, offset + FIELD_OFFSET_HOST, maxLimit);
    rackRO.wrap(buffer, hostRO.limit() + FIELD_OFFSET_RACK, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaClusterBrokerFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, offset + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (null == rackRO.tryWrap(buffer, hostRO.limit() + FIELD_OFFSET_RACK, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return rackRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CLUSTER_BROKER [brokerId=%d, host=%s, port=%d, rack=%s]", brokerId(), hostRO.asString(), port(), rackRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<KafkaClusterBrokerFW> {
    private static final int INDEX_BROKER_ID = 0;

    private static final int INDEX_HOST = 1;

    private static final int INDEX_PORT = 2;

    private static final int INDEX_RACK = 3;

    public static final String DEFAULT_RACK = null;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder hostRW = new String16FW.Builder();

    private final String16FW.Builder rackRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaClusterBrokerFW());
    }

    public Builder brokerId(int value) {
      assert lastFieldSet == INDEX_BROKER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_BROKER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_BROKER_ID;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder host() {
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(String16FW value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PORT;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder rack() {
      assert lastFieldSet == INDEX_RACK - 1;
      return rackRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder rack(String value) {
      String16FW.Builder rackRW = rack();
      rackRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
      return this;
    }

    public Builder rack(String16FW value) {
      String16FW.Builder rackRW = rack();
      rackRW.set(value);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
      return this;
    }

    public Builder rack(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder rackRW = rack();
      rackRW.set(buffer, offset, length);
      lastFieldSet = INDEX_RACK;
      limit(rackRW.build().limit());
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
    public Builder set(KafkaClusterBrokerFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaClusterBrokerFW build() {
      if (lastFieldSet < INDEX_RACK) {
        rack((String) null);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
