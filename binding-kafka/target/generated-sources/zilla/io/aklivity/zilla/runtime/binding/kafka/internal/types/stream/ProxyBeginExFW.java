// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.ProxyAddressFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.ProxyInfoFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProxyBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_ADDRESS = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_INFOS = 0;

  private final ProxyAddressFW addressRO = new ProxyAddressFW();

  private final Array32FW<ProxyInfoFW> infosRO = new Array32FW<ProxyInfoFW>(new ProxyInfoFW());

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public ProxyAddressFW address() {
    return addressRO;
  }

  public Array32FW<ProxyInfoFW> infos() {
    return infosRO;
  }

  @Override
  public ProxyBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    addressRO.wrap(buffer, offset + FIELD_OFFSET_ADDRESS, maxLimit);
    infosRO.wrap(buffer, addressRO.limit() + FIELD_OFFSET_INFOS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProxyBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == addressRO.tryWrap(buffer, offset + FIELD_OFFSET_ADDRESS, maxLimit)) {
      return null;
    }
    if (null == infosRO.tryWrap(buffer, addressRO.limit() + FIELD_OFFSET_INFOS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return infosRO.limit();
  }

  @Override
  public String toString() {
    return String.format("PROXY_BEGIN_EX [compositeId=%d, typeId=%d, address=%s, infos=%s]", compositeId(), typeId(), address(), infos());
  }

  public static final class Builder extends Flyweight.Builder<ProxyBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_ADDRESS = 2;

    private static final int INDEX_INFOS = 3;

    private static final int FIELD_COUNT = 4;

    private final ProxyAddressFW.Builder addressRW = new ProxyAddressFW.Builder();

    private final Array32FW.Builder<ProxyInfoFW.Builder, ProxyInfoFW> infosRW = new Array32FW.Builder<ProxyInfoFW.Builder, ProxyInfoFW>(new ProxyInfoFW.Builder(), new ProxyInfoFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProxyBeginExFW());
    }

    public Builder compositeId(long value) {
      assert lastFieldSet == INDEX_COMPOSITE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_COMPOSITE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_COMPOSITE_ID;
      limit(newLimit);
      return this;
    }

    public Builder typeId(int value) {
      if (lastFieldSet < INDEX_COMPOSITE_ID) {
        compositeId(DEFAULT_COMPOSITE_ID);
      }
      assert lastFieldSet == INDEX_TYPE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TYPE_ID;
      limit(newLimit);
      return this;
    }

    public Builder address(Consumer<ProxyAddressFW.Builder> mutator) {
      assert lastFieldSet == INDEX_ADDRESS - 1;
      ProxyAddressFW.Builder addressRW = this.addressRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(addressRW);
      limit(addressRW.build().limit());
      lastFieldSet = INDEX_ADDRESS;
      return this;
    }

    public Builder address(ProxyAddressFW field) {
      assert lastFieldSet == INDEX_ADDRESS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ADDRESS;
      return this;
    }

    public Builder infos(Consumer<Array32FW.Builder<ProxyInfoFW.Builder, ProxyInfoFW>> mutator) {
      if (lastFieldSet < INDEX_ADDRESS) {
        address(b -> { });
      }
      assert lastFieldSet == INDEX_INFOS - 1;
      Array32FW.Builder<ProxyInfoFW.Builder, ProxyInfoFW> infosRW = this.infosRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(infosRW);
      limit(infosRW.build().limit());
      lastFieldSet = INDEX_INFOS;
      return this;
    }

    public Builder infos(Array32FW<ProxyInfoFW> field) {
      if (lastFieldSet < INDEX_ADDRESS) {
        address(b -> { });
      }
      assert lastFieldSet == INDEX_INFOS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_INFOS;
      return this;
    }

    public Builder infosItem(Consumer<ProxyInfoFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ADDRESS) {
        address(b -> { });
      }
      assert lastFieldSet >= INDEX_INFOS - 1;
      if (lastFieldSet < INDEX_INFOS) {
        infosRW.wrap(buffer(), limit(), maxLimit());
      }
      infosRW.item(mutator);
      limit(infosRW.build().limit());
      lastFieldSet = INDEX_INFOS;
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
    public Builder set(ProxyBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProxyBeginExFW build() {
      if (lastFieldSet < INDEX_INFOS) {
        infos(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
