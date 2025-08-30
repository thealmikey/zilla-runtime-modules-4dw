// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaConfigFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaResourceTypeFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaResourceFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_CONFIGS = 0;

  private final KafkaResourceTypeFW typeRO = new KafkaResourceTypeFW();

  private final String16FW nameRO = new String16FW();

  private final Array32FW<KafkaConfigFW> configsRO = new Array32FW<KafkaConfigFW>(new KafkaConfigFW());

  public KafkaResourceTypeFW type() {
    return typeRO;
  }

  public String16FW name() {
    return nameRO;
  }

  public Array32FW<KafkaConfigFW> configs() {
    return configsRO;
  }

  @Override
  public KafkaResourceFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    typeRO.wrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit);
    nameRO.wrap(buffer, typeRO.limit() + FIELD_OFFSET_NAME, maxLimit);
    configsRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaResourceFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == typeRO.tryWrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, typeRO.limit() + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (null == configsRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_CONFIGS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return configsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_RESOURCE [type=%s, name=%s, configs=%s]", type(), nameRO.asString(), configs());
  }

  public static final class Builder extends Flyweight.Builder<KafkaResourceFW> {
    private static final int INDEX_TYPE = 0;

    private static final int INDEX_NAME = 1;

    private static final int INDEX_CONFIGS = 2;

    private static final int FIELD_COUNT = 3;

    private final KafkaResourceTypeFW.Builder typeRW = new KafkaResourceTypeFW.Builder();

    private final String16FW.Builder nameRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = new Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>(new KafkaConfigFW.Builder(), new KafkaConfigFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaResourceFW());
    }

    public Builder type(Consumer<KafkaResourceTypeFW.Builder> mutator) {
      assert lastFieldSet == INDEX_TYPE - 1;
      KafkaResourceTypeFW.Builder typeRW = this.typeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(typeRW);
      limit(typeRW.build().limit());
      lastFieldSet = INDEX_TYPE;
      return this;
    }

    public Builder type(KafkaResourceTypeFW field) {
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TYPE;
      return this;
    }

    private String16FW.Builder name() {
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(String value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(String16FW value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder configs(
        Consumer<Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW>> mutator) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      Array32FW.Builder<KafkaConfigFW.Builder, KafkaConfigFW> configsRW = this.configsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(configsRW);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configs(Array32FW<KafkaConfigFW> field) {
      assert lastFieldSet == INDEX_CONFIGS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CONFIGS;
      return this;
    }

    public Builder configsItem(Consumer<KafkaConfigFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_CONFIGS - 1;
      if (lastFieldSet < INDEX_CONFIGS) {
        configsRW.wrap(buffer(), limit(), maxLimit());
      }
      configsRW.item(mutator);
      limit(configsRW.build().limit());
      lastFieldSet = INDEX_CONFIGS;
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
    public Builder set(KafkaResourceFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaResourceFW build() {
      if (lastFieldSet < INDEX_CONFIGS) {
        configs(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
