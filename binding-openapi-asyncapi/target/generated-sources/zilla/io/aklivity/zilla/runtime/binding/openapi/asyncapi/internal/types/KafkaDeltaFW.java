// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaDeltaFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  public static final int FIELD_OFFSET_ANCESTOR_OFFSET = 0;

  private static final int FIELD_SIZE_ANCESTOR_OFFSET = 8;

  private KafkaDeltaTypeFW typeRO = new KafkaDeltaTypeFW();

  public KafkaDeltaTypeFW type() {
    return typeRO;
  }

  public long ancestorOffset() {
    return buffer().getLong(typeRO.limit() + FIELD_OFFSET_ANCESTOR_OFFSET);
  }

  @Override
  public KafkaDeltaFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    typeRO.wrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaDeltaFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == typeRO.tryWrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return typeRO.limit() + FIELD_OFFSET_ANCESTOR_OFFSET + FIELD_SIZE_ANCESTOR_OFFSET;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_DELTA [type=%s, ancestorOffset=%d]", type(), ancestorOffset());
  }

  public static final class Builder extends Flyweight.Builder<KafkaDeltaFW> {
    private static final int INDEX_TYPE = 0;

    public static final KafkaDeltaType DEFAULT_TYPE = KafkaDeltaType.NONE;

    private static final int INDEX_ANCESTOR_OFFSET = 1;

    public static final long DEFAULT_ANCESTOR_OFFSET = -1;

    private static final int FIELD_COUNT = 2;

    private final KafkaDeltaTypeFW.Builder typeRW = new KafkaDeltaTypeFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaDeltaFW());
    }

    public Builder type(Consumer<KafkaDeltaTypeFW.Builder> mutator) {
      assert lastFieldSet == INDEX_TYPE - 1;
      KafkaDeltaTypeFW.Builder typeRW = this.typeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(typeRW);
      limit(typeRW.build().limit());
      lastFieldSet = INDEX_TYPE;
      return this;
    }

    public Builder type(KafkaDeltaTypeFW field) {
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TYPE;
      return this;
    }

    public Builder ancestorOffset(long value) {
      if (lastFieldSet < INDEX_TYPE) {
        type(b -> b.set(DEFAULT_TYPE));
      }
      assert lastFieldSet == INDEX_ANCESTOR_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_ANCESTOR_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ANCESTOR_OFFSET;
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
    public Builder set(KafkaDeltaFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaDeltaFW build() {
      if (lastFieldSet < INDEX_ANCESTOR_OFFSET) {
        ancestorOffset(DEFAULT_ANCESTOR_OFFSET);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
