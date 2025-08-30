// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyAddressUnixFW extends Flyweight {
  public static final int FIELD_OFFSET_PROTOCOL = 0;

  public static final int FIELD_OFFSET_SOURCE = 0;

  public static final int FIELD_OFFSET_DESTINATION = 0;

  private final ProxyAddressProtocolFW protocolRO = new ProxyAddressProtocolFW();

  private final OctetsFW sourceRO = new OctetsFW();

  private final OctetsFW destinationRO = new OctetsFW();

  public ProxyAddressProtocolFW protocol() {
    return protocolRO;
  }

  public OctetsFW source() {
    return sourceRO;
  }

  public OctetsFW destination() {
    return destinationRO;
  }

  @Override
  public ProxyAddressUnixFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    protocolRO.wrap(buffer, offset + FIELD_OFFSET_PROTOCOL, maxLimit);
    sourceRO.wrap(buffer, protocolRO.limit() + FIELD_OFFSET_SOURCE, protocolRO.limit() + FIELD_OFFSET_SOURCE + 108);
    destinationRO.wrap(buffer, sourceRO.limit() + FIELD_OFFSET_DESTINATION, sourceRO.limit() + FIELD_OFFSET_DESTINATION + 108);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProxyAddressUnixFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == protocolRO.tryWrap(buffer, offset + FIELD_OFFSET_PROTOCOL, maxLimit)) {
      return null;
    }
    int limit;
    limit = protocolRO.limit() + FIELD_OFFSET_SOURCE + 108;
    if (limit > maxLimit || null == sourceRO.tryWrap(buffer, protocolRO.limit() + FIELD_OFFSET_SOURCE, limit)) {
      return null;
    }
    limit = sourceRO.limit() + FIELD_OFFSET_DESTINATION + 108;
    if (limit > maxLimit || null == destinationRO.tryWrap(buffer, sourceRO.limit() + FIELD_OFFSET_DESTINATION, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return destinationRO.limit();
  }

  @Override
  public String toString() {
    return String.format("PROXY_ADDRESS_UNIX [protocol=%s, source=%s, destination=%s]", protocol(), source(), destination());
  }

  public static final class Builder extends Flyweight.Builder<ProxyAddressUnixFW> {
    private static final int INDEX_PROTOCOL = 0;

    private static final int INDEX_SOURCE = 1;

    private static final int INDEX_DESTINATION = 2;

    private static final int FIELD_COUNT = 3;

    private final ProxyAddressProtocolFW.Builder protocolRW = new ProxyAddressProtocolFW.Builder();

    private final OctetsFW.Builder sourceRW = new OctetsFW.Builder();

    private final OctetsFW.Builder destinationRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProxyAddressUnixFW());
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

    private OctetsFW.Builder source() {
      assert lastFieldSet == INDEX_SOURCE - 1;
      int newLimit = limit() + 108;
      checkLimit(newLimit, maxLimit());
      return sourceRW.wrap(buffer(), limit(), newLimit);
    }

    public Builder source(OctetsFW value) {
      OctetsFW.Builder sourceRW = source();
      sourceRW.set(value);
      int expectedLimit = sourceRW.maxLimit();
      int actualLimit = sourceRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"source\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(sourceRW.maxLimit());
      lastFieldSet = INDEX_SOURCE;
      return this;
    }

    public Builder source(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder sourceRW = source();
      mutator.accept(sourceRW);
      int expectedLimit = sourceRW.maxLimit();
      int actualLimit = sourceRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"source\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(sourceRW.maxLimit());
      lastFieldSet = INDEX_SOURCE;
      return this;
    }

    public Builder source(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder sourceRW = source();
      int fieldSize = sourceRW.maxLimit() - limit();
      if (length != fieldSize) {
        throw new IllegalArgumentException(String.format("Invalid length %d for field \"source\", expected %d", length, fieldSize));
      }
      sourceRW.set(buffer, offset, length);
      limit(sourceRW.build().limit());
      lastFieldSet = INDEX_SOURCE;
      return this;
    }

    private OctetsFW.Builder destination() {
      assert lastFieldSet == INDEX_DESTINATION - 1;
      int newLimit = limit() + 108;
      checkLimit(newLimit, maxLimit());
      return destinationRW.wrap(buffer(), limit(), newLimit);
    }

    public Builder destination(OctetsFW value) {
      OctetsFW.Builder destinationRW = destination();
      destinationRW.set(value);
      int expectedLimit = destinationRW.maxLimit();
      int actualLimit = destinationRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"destination\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(destinationRW.maxLimit());
      lastFieldSet = INDEX_DESTINATION;
      return this;
    }

    public Builder destination(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder destinationRW = destination();
      mutator.accept(destinationRW);
      int expectedLimit = destinationRW.maxLimit();
      int actualLimit = destinationRW.build().limit();
      if (actualLimit != expectedLimit) {
        throw new IllegalStateException(String.format("%d instead of %d bytes have been set for field \"destination\"", actualLimit - limit(), expectedLimit - limit()));
      }
      limit(destinationRW.maxLimit());
      lastFieldSet = INDEX_DESTINATION;
      return this;
    }

    public Builder destination(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder destinationRW = destination();
      int fieldSize = destinationRW.maxLimit() - limit();
      if (length != fieldSize) {
        throw new IllegalArgumentException(String.format("Invalid length %d for field \"destination\", expected %d", length, fieldSize));
      }
      destinationRW.set(buffer, offset, length);
      limit(destinationRW.build().limit());
      lastFieldSet = INDEX_DESTINATION;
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
    public Builder set(ProxyAddressUnixFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProxyAddressUnixFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
