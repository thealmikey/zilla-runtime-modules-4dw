// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.metadata;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class BrokerMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_NODE_ID = 0;

  private static final int FIELD_SIZE_NODE_ID = 4;

  public static final int FIELD_OFFSET_HOST = FIELD_OFFSET_NODE_ID + FIELD_SIZE_NODE_ID;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  public static final int FIELD_OFFSET_RACK = FIELD_OFFSET_PORT + FIELD_SIZE_PORT;

  private final String16FW hostRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW rackRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int nodeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_NODE_ID, ByteOrder.BIG_ENDIAN);
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT, ByteOrder.BIG_ENDIAN);
  }

  public String16FW rack() {
    return rackRO;
  }

  @Override
  public BrokerMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    hostRO.wrap(buffer, offset + FIELD_OFFSET_HOST, maxLimit);
    rackRO.wrap(buffer, hostRO.limit() + FIELD_OFFSET_RACK, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public BrokerMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return String.format("BROKER_METADATA [nodeId=%d, host=%s, port=%d, rack=%s]", nodeId(), hostRO.asString(), port(), rackRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<BrokerMetadataFW> {
    private static final int INDEX_NODE_ID = 0;

    private static final int INDEX_HOST = 1;

    private static final int INDEX_PORT = 2;

    private static final int INDEX_RACK = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder hostRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder rackRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new BrokerMetadataFW());
    }

    public Builder nodeId(int value) {
      assert lastFieldSet == INDEX_NODE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_NODE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_NODE_ID;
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
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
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
    public Builder set(BrokerMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public BrokerMetadataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
