// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaAlterConfigsRequestBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_RESOURCES = 0;

  public static final int FIELD_OFFSET_VALIDATE_ONLY = 0;

  private static final int FIELD_SIZE_VALIDATE_ONLY = 1;

  private final Array32FW<KafkaResourceFW> resourcesRO = new Array32FW<KafkaResourceFW>(new KafkaResourceFW());

  public Array32FW<KafkaResourceFW> resources() {
    return resourcesRO;
  }

  public int validateOnly() {
    return (int)(buffer().getByte(resourcesRO.limit() + FIELD_OFFSET_VALIDATE_ONLY) & 0xFF);
  }

  @Override
  public KafkaAlterConfigsRequestBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    resourcesRO.wrap(buffer, offset + FIELD_OFFSET_RESOURCES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaAlterConfigsRequestBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == resourcesRO.tryWrap(buffer, offset + FIELD_OFFSET_RESOURCES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return resourcesRO.limit() + FIELD_OFFSET_VALIDATE_ONLY + FIELD_SIZE_VALIDATE_ONLY;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_ALTER_CONFIGS_REQUEST_BEGIN_EX [resources=%s, validateOnly=%d]", resources(), validateOnly());
  }

  public static final class Builder extends Flyweight.Builder<KafkaAlterConfigsRequestBeginExFW> {
    private static final int INDEX_RESOURCES = 0;

    private static final int INDEX_VALIDATE_ONLY = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<KafkaResourceFW.Builder, KafkaResourceFW> resourcesRW = new Array32FW.Builder<KafkaResourceFW.Builder, KafkaResourceFW>(new KafkaResourceFW.Builder(), new KafkaResourceFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaAlterConfigsRequestBeginExFW());
    }

    public Builder resources(
        Consumer<Array32FW.Builder<KafkaResourceFW.Builder, KafkaResourceFW>> mutator) {
      assert lastFieldSet == INDEX_RESOURCES - 1;
      Array32FW.Builder<KafkaResourceFW.Builder, KafkaResourceFW> resourcesRW = this.resourcesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(resourcesRW);
      limit(resourcesRW.build().limit());
      lastFieldSet = INDEX_RESOURCES;
      return this;
    }

    public Builder resources(Array32FW<KafkaResourceFW> field) {
      assert lastFieldSet == INDEX_RESOURCES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_RESOURCES;
      return this;
    }

    public Builder resourcesItem(Consumer<KafkaResourceFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_RESOURCES - 1;
      if (lastFieldSet < INDEX_RESOURCES) {
        resourcesRW.wrap(buffer(), limit(), maxLimit());
      }
      resourcesRW.item(mutator);
      limit(resourcesRW.build().limit());
      lastFieldSet = INDEX_RESOURCES;
      return this;
    }

    public Builder validateOnly(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"validateOnly\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"validateOnly\"", value));
      }
      if (lastFieldSet < INDEX_RESOURCES) {
        resources(b -> { });
      }
      assert lastFieldSet == INDEX_VALIDATE_ONLY - 1;
      int newLimit = limit() + FIELD_SIZE_VALIDATE_ONLY;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_VALIDATE_ONLY;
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
    public Builder set(KafkaAlterConfigsRequestBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaAlterConfigsRequestBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
