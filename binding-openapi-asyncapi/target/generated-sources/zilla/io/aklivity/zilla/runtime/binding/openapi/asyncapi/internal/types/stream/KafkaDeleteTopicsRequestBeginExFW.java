// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDeleteTopicsRequestBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_NAMES = 0;

  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  private final Array32FW<String16FW> namesRO = new Array32FW<String16FW>(new String16FW());

  public Array32FW<String16FW> names() {
    return namesRO;
  }

  public int timeout() {
    return buffer().getInt(namesRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  @Override
  public KafkaDeleteTopicsRequestBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    namesRO.wrap(buffer, offset + FIELD_OFFSET_NAMES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDeleteTopicsRequestBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == namesRO.tryWrap(buffer, offset + FIELD_OFFSET_NAMES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return namesRO.limit() + FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_DELETE_TOPICS_REQUEST_BEGIN_EX [names=%s, timeout=%d]", names(), timeout());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDeleteTopicsRequestBeginExFW> {
    private static final int INDEX_NAMES = 0;

    private static final int INDEX_TIMEOUT = 1;

    private static final int FIELD_COUNT = 2;

    private final Array32FW.Builder<String16FW.Builder, String16FW> namesRW = new Array32FW.Builder<String16FW.Builder, String16FW>(new String16FW.Builder(), new String16FW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDeleteTopicsRequestBeginExFW());
    }

    public Builder names(Consumer<Array32FW.Builder<String16FW.Builder, String16FW>> mutator) {
      assert lastFieldSet == INDEX_NAMES - 1;
      Array32FW.Builder<String16FW.Builder, String16FW> namesRW = this.namesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(namesRW);
      limit(namesRW.build().limit());
      lastFieldSet = INDEX_NAMES;
      return this;
    }

    public Builder names(Array32FW<String16FW> field) {
      assert lastFieldSet == INDEX_NAMES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_NAMES;
      return this;
    }

    public Builder namesItem(Consumer<String16FW.Builder> mutator) {
      assert lastFieldSet >= INDEX_NAMES - 1;
      if (lastFieldSet < INDEX_NAMES) {
        namesRW.wrap(buffer(), limit(), maxLimit());
      }
      namesRW.item(mutator);
      limit(namesRW.build().limit());
      lastFieldSet = INDEX_NAMES;
      return this;
    }

    public Builder timeout(int value) {
      if (lastFieldSet < INDEX_NAMES) {
        names(b -> { });
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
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
    public Builder set(KafkaDeleteTopicsRequestBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDeleteTopicsRequestBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
