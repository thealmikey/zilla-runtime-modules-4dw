// TODO: license
package io.aklivity.zilla.runtime.binding.ws.internal.types.stream;

import io.aklivity.zilla.runtime.binding.ws.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.ws.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.ws.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class WsDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_INFO = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private final OctetsFW infoRO = new OctetsFW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public int flags() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public OctetsFW info() {
    return infoRO;
  }

  @Override
  public WsDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    infoRO.wrap(buffer, offset + FIELD_OFFSET_INFO, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public WsDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == infoRO.tryWrap(buffer, offset + FIELD_OFFSET_INFO, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return infoRO.limit();
  }

  @Override
  public String toString() {
    return String.format("WS_DATA_EX [compositeId=%d, typeId=%d, flags=%d, info=%s]", compositeId(), typeId(), flags(), info());
  }

  public static final class Builder extends Flyweight.Builder<WsDataExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_FLAGS = 2;

    private static final int INDEX_INFO = 3;

    private static final int FIELD_COUNT = 4;

    private final OctetsFW.Builder infoRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new WsDataExFW());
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

    public Builder flags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flags\"", value));
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder info() {
      assert lastFieldSet == INDEX_INFO - 1;
      return infoRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder info(OctetsFW value) {
      OctetsFW.Builder infoRW = info();
      infoRW.set(value);
      limit(infoRW.build().limit());
      lastFieldSet = INDEX_INFO;
      return this;
    }

    public Builder info(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder infoRW = info();
      mutator.accept(infoRW);
      limit(infoRW.build().limit());
      lastFieldSet = INDEX_INFO;
      return this;
    }

    public Builder info(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder infoRW = info();
      infoRW.set(buffer, offset, length);
      limit(infoRW.build().limit());
      lastFieldSet = INDEX_INFO;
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
    public Builder set(WsDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public WsDataExFW build() {
      if (lastFieldSet < INDEX_INFO) {
        info(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
