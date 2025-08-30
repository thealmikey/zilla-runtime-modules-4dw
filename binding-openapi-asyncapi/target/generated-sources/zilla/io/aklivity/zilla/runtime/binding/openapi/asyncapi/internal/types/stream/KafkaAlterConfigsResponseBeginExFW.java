// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaAlterConfigsResponseBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_THROTTLE = 0;

  private static final int FIELD_SIZE_THROTTLE = 4;

  public static final int FIELD_OFFSET_RESOURCES = FIELD_OFFSET_THROTTLE + FIELD_SIZE_THROTTLE;

  private final Array32FW<KafkaResourceStatusFW> resourcesRO = new Array32FW<KafkaResourceStatusFW>(new KafkaResourceStatusFW());

  public int throttle() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE);
  }

  public Array32FW<KafkaResourceStatusFW> resources() {
    return resourcesRO;
  }

  @Override
  public KafkaAlterConfigsResponseBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    resourcesRO.wrap(buffer, offset + FIELD_OFFSET_RESOURCES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaAlterConfigsResponseBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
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
    return resourcesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_ALTER_CONFIGS_RESPONSE_BEGIN_EX [throttle=%d, resources=%s]", throttle(), resources());
  }

  public static final class Builder extends Flyweight.Builder<KafkaAlterConfigsResponseBeginExFW> {
    private static final int INDEX_THROTTLE = 0;

    private static final int INDEX_RESOURCES = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<KafkaResourceStatusFW.Builder, KafkaResourceStatusFW> resourcesRW = new Array32FW.Builder<KafkaResourceStatusFW.Builder, KafkaResourceStatusFW>(new KafkaResourceStatusFW.Builder(), new KafkaResourceStatusFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaAlterConfigsResponseBeginExFW());
    }

    public Builder throttle(int value) {
      assert lastFieldSet == INDEX_THROTTLE - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_THROTTLE;
      limit(newLimit);
      return this;
    }

    public Builder resources(
        Consumer<Array32FW.Builder<KafkaResourceStatusFW.Builder, KafkaResourceStatusFW>> mutator) {
      assert lastFieldSet == INDEX_RESOURCES - 1;
      Array32FW.Builder<KafkaResourceStatusFW.Builder, KafkaResourceStatusFW> resourcesRW = this.resourcesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(resourcesRW);
      limit(resourcesRW.build().limit());
      lastFieldSet = INDEX_RESOURCES;
      return this;
    }

    public Builder resources(Array32FW<KafkaResourceStatusFW> field) {
      assert lastFieldSet == INDEX_RESOURCES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_RESOURCES;
      return this;
    }

    public Builder resourcesItem(Consumer<KafkaResourceStatusFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_RESOURCES - 1;
      if (lastFieldSet < INDEX_RESOURCES) {
        resourcesRW.wrap(buffer(), limit(), maxLimit());
      }
      resourcesRW.item(mutator);
      limit(resourcesRW.build().limit());
      lastFieldSet = INDEX_RESOURCES;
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
    public Builder set(KafkaAlterConfigsResponseBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaAlterConfigsResponseBeginExFW build() {
      if (lastFieldSet < INDEX_RESOURCES) {
        resources(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
