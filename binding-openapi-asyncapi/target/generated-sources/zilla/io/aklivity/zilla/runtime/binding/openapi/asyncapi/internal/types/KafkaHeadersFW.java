// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaHeadersFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME_LEN = 0;

  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_VALUES = 0;

  private final Varint32FW nameLenRO = new Varint32FW();

  private final OctetsFW nameRO = new OctetsFW();

  private final Array32FW<KafkaValueMatchFW> valuesRO = new Array32FW<KafkaValueMatchFW>(new KafkaValueMatchFW());

  public int nameLen() {
    return nameLenRO.value();
  }

  public OctetsFW name() {
    return nameRO;
  }

  public Array32FW<KafkaValueMatchFW> values() {
    return valuesRO;
  }

  @Override
  public KafkaHeadersFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameLenRO.wrap(buffer, offset + FIELD_OFFSET_NAME_LEN, maxLimit);
    nameRO.wrap(buffer, nameLenRO.limit() + FIELD_OFFSET_NAME, nameLenRO.limit() + FIELD_OFFSET_NAME + (int) nameLen());
    valuesRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUES, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaHeadersFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameLenRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME_LEN, maxLimit)) {
      return null;
    }
    int limit;
    limit = nameLenRO.limit() + FIELD_OFFSET_NAME + (int) nameLen();
    if (limit > maxLimit || null == nameRO.tryWrap(buffer, nameLenRO.limit() + FIELD_OFFSET_NAME, limit)) {
      return null;
    }
    if (null == valuesRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUES, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valuesRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_HEADERS [nameLen=%s, name=%s, values=%s]", nameLen(), name(), values());
  }

  public static final class Builder extends Flyweight.Builder<KafkaHeadersFW> {
    private static final int INDEX_NAME_LEN = 0;

    public static final int DEFAULT_NAME_LEN = 0;

    private static final int INDEX_NAME = 1;

    private static final int INDEX_VALUES = 2;

    private static final int FIELD_COUNT = 3;

    private int dynamicValueNameLen;

    private final Varint32FW.Builder nameLenRW = new Varint32FW.Builder();

    private final OctetsFW.Builder nameRW = new OctetsFW.Builder();

    private final Array32FW.Builder<KafkaValueMatchFW.Builder, KafkaValueMatchFW> valuesRW = new Array32FW.Builder<KafkaValueMatchFW.Builder, KafkaValueMatchFW>(new KafkaValueMatchFW.Builder(), new KafkaValueMatchFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaHeadersFW());
    }

    public Builder nameLen(int value) {
      assert lastFieldSet == INDEX_NAME_LEN - 1;
      Varint32FW.Builder nameLenRW = this.nameLenRW.wrap(buffer(), limit(), maxLimit());
      nameLenRW.set(value);
      dynamicValueNameLen = value;
      limit(nameLenRW.build().limit());
      lastFieldSet = INDEX_NAME_LEN;
      return this;
    }

    public Builder nameLen(Varint32FW field) {
      assert lastFieldSet == INDEX_NAME_LEN - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_NAME_LEN;
      return this;
    }

    private OctetsFW.Builder name() {
      if (lastFieldSet < INDEX_NAME_LEN) {
        nameLen(DEFAULT_NAME_LEN);
      }
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder nameRW = name();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"name\" that does not default to null");
      }
      nameRW.set(value);
      newLimit = nameRW.build().limit();
      size$ = newLimit - limit();
      if (size$ != dynamicValueNameLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"name\", does not match value %d set in %s", size$, dynamicValueNameLen, "nameLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_NAME;
      return this;
    }

    public Builder name(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder nameRW = name();
      mutator.accept(nameRW);
      int newLimit = nameRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueNameLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"name\", does not match value %d set in %s", size$, dynamicValueNameLen, "nameLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_NAME;
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      int newLimit = nameRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueNameLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"name\", does not match value %d set in %s", size$, dynamicValueNameLen, "nameLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_NAME;
      return this;
    }

    public Builder values(
        Consumer<Array32FW.Builder<KafkaValueMatchFW.Builder, KafkaValueMatchFW>> mutator) {
      assert lastFieldSet == INDEX_VALUES - 1;
      Array32FW.Builder<KafkaValueMatchFW.Builder, KafkaValueMatchFW> valuesRW = this.valuesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(valuesRW);
      limit(valuesRW.build().limit());
      lastFieldSet = INDEX_VALUES;
      return this;
    }

    public Builder values(Array32FW<KafkaValueMatchFW> field) {
      assert lastFieldSet == INDEX_VALUES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VALUES;
      return this;
    }

    public Builder valuesItem(Consumer<KafkaValueMatchFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_VALUES - 1;
      if (lastFieldSet < INDEX_VALUES) {
        valuesRW.wrap(buffer(), limit(), maxLimit());
      }
      valuesRW.item(mutator);
      limit(valuesRW.build().limit());
      lastFieldSet = INDEX_VALUES;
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
    public Builder set(KafkaHeadersFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaHeadersFW build() {
      if (lastFieldSet < INDEX_VALUES) {
        values(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
