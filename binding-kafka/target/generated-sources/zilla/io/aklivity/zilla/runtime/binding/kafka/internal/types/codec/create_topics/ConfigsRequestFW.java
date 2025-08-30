// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.create_topics;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import java.nio.ByteOrder;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConfigsRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_CONFIG_COUNT = 0;

  private static final int FIELD_SIZE_CONFIG_COUNT = 4;

  public int configCount() {
    return buffer().getInt(offset() + FIELD_OFFSET_CONFIG_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ConfigsRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConfigsRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_CONFIG_COUNT + FIELD_SIZE_CONFIG_COUNT;
  }

  @Override
  public String toString() {
    return String.format("CONFIGS_REQUEST [configCount=%d]", configCount());
  }

  public static final class Builder extends Flyweight.Builder<ConfigsRequestFW> {
    private static final int INDEX_CONFIG_COUNT = 0;

    private static final int FIELD_COUNT = 1;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConfigsRequestFW());
    }

    public Builder configCount(int value) {
      assert lastFieldSet == INDEX_CONFIG_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_CONFIG_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CONFIG_COUNT;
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
    public Builder set(ConfigsRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConfigsRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
