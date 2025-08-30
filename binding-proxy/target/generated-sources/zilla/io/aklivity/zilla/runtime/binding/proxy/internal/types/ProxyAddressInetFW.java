// TODO: license
package io.aklivity.zilla.runtime.binding.proxy.internal.types;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyAddressInetFW extends Flyweight {
  public static final int FIELD_OFFSET_PROTOCOL = 0;

  public static final int FIELD_OFFSET_SOURCE = 0;

  public static final int FIELD_OFFSET_DESTINATION = 0;

  public static final int FIELD_OFFSET_SOURCE_PORT = 0;

  private static final int FIELD_SIZE_SOURCE_PORT = 2;

  public static final int FIELD_OFFSET_DESTINATION_PORT = FIELD_OFFSET_SOURCE_PORT + FIELD_SIZE_SOURCE_PORT;

  private static final int FIELD_SIZE_DESTINATION_PORT = 2;

  private final ProxyAddressProtocolFW protocolRO = new ProxyAddressProtocolFW();

  private final String16FW sourceRO = new String16FW();

  private final String16FW destinationRO = new String16FW();

  public ProxyAddressProtocolFW protocol() {
    return protocolRO;
  }

  public String16FW source() {
    return sourceRO;
  }

  public String16FW destination() {
    return destinationRO;
  }

  public int sourcePort() {
    return (int)(buffer().getShort(destinationRO.limit() + FIELD_OFFSET_SOURCE_PORT) & 0xFFFF);
  }

  public int destinationPort() {
    return (int)(buffer().getShort(destinationRO.limit() + FIELD_OFFSET_DESTINATION_PORT) & 0xFFFF);
  }

  @Override
  public ProxyAddressInetFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    protocolRO.wrap(buffer, offset + FIELD_OFFSET_PROTOCOL, maxLimit);
    sourceRO.wrap(buffer, protocolRO.limit() + FIELD_OFFSET_SOURCE, maxLimit);
    destinationRO.wrap(buffer, sourceRO.limit() + FIELD_OFFSET_DESTINATION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProxyAddressInetFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == protocolRO.tryWrap(buffer, offset + FIELD_OFFSET_PROTOCOL, maxLimit)) {
      return null;
    }
    if (null == sourceRO.tryWrap(buffer, protocolRO.limit() + FIELD_OFFSET_SOURCE, maxLimit)) {
      return null;
    }
    if (null == destinationRO.tryWrap(buffer, sourceRO.limit() + FIELD_OFFSET_DESTINATION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return destinationRO.limit() + FIELD_OFFSET_DESTINATION_PORT + FIELD_SIZE_DESTINATION_PORT;
  }

  @Override
  public String toString() {
    return String.format("PROXY_ADDRESS_INET [protocol=%s, source=%s, destination=%s, sourcePort=%d, destinationPort=%d]", protocol(), sourceRO.asString(), destinationRO.asString(), sourcePort(), destinationPort());
  }

  public static final class Builder extends Flyweight.Builder<ProxyAddressInetFW> {
    private static final int INDEX_PROTOCOL = 0;

    private static final int INDEX_SOURCE = 1;

    private static final int INDEX_DESTINATION = 2;

    private static final int INDEX_SOURCE_PORT = 3;

    private static final int INDEX_DESTINATION_PORT = 4;

    private static final int FIELD_COUNT = 5;

    private final ProxyAddressProtocolFW.Builder protocolRW = new ProxyAddressProtocolFW.Builder();

    private final String16FW.Builder sourceRW = new String16FW.Builder();

    private final String16FW.Builder destinationRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProxyAddressInetFW());
    }

    public Builder protocol(Consumer<ProxyAddressProtocolFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROTOCOL - 1;
      ProxyAddressProtocolFW.Builder protocolRW = this.protocolRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(protocolRW);
      limit(protocolRW.build().limit());
      lastFieldSet = INDEX_PROTOCOL;
      return this;
    }

    public Builder protocol(ProxyAddressProtocolFW field) {
      assert lastFieldSet == INDEX_PROTOCOL - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROTOCOL;
      return this;
    }

    private String16FW.Builder source() {
      assert lastFieldSet == INDEX_SOURCE - 1;
      return sourceRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder source(String value) {
      String16FW.Builder sourceRW = source();
      sourceRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SOURCE;
      limit(sourceRW.build().limit());
      return this;
    }

    public Builder source(String16FW value) {
      String16FW.Builder sourceRW = source();
      sourceRW.set(value);
      lastFieldSet = INDEX_SOURCE;
      limit(sourceRW.build().limit());
      return this;
    }

    public Builder source(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder sourceRW = source();
      sourceRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SOURCE;
      limit(sourceRW.build().limit());
      return this;
    }

    private String16FW.Builder destination() {
      assert lastFieldSet == INDEX_DESTINATION - 1;
      return destinationRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder destination(String value) {
      String16FW.Builder destinationRW = destination();
      destinationRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_DESTINATION;
      limit(destinationRW.build().limit());
      return this;
    }

    public Builder destination(String16FW value) {
      String16FW.Builder destinationRW = destination();
      destinationRW.set(value);
      lastFieldSet = INDEX_DESTINATION;
      limit(destinationRW.build().limit());
      return this;
    }

    public Builder destination(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder destinationRW = destination();
      destinationRW.set(buffer, offset, length);
      lastFieldSet = INDEX_DESTINATION;
      limit(destinationRW.build().limit());
      return this;
    }

    public Builder sourcePort(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"sourcePort\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"sourcePort\"", value));
      }
      assert lastFieldSet == INDEX_SOURCE_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_SOURCE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_SOURCE_PORT;
      limit(newLimit);
      return this;
    }

    public Builder destinationPort(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"destinationPort\"", value));
      }
      if (value > 0xFFFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"destinationPort\"", value));
      }
      assert lastFieldSet == INDEX_DESTINATION_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_DESTINATION_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), (short)(value & 0xFFFF));
      lastFieldSet = INDEX_DESTINATION_PORT;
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
    public Builder set(ProxyAddressInetFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProxyAddressInetFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
