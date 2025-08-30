// TODO: license
package io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.stream;

import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.Varint32FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_TYPE = 0;

  public static final int FIELD_OFFSET_NAME_LEN = 0;

  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_VALUE_LEN = 0;

  public static final int FIELD_OFFSET_VALUE = 0;

  private final GrpcTypeFW typeRO = new GrpcTypeFW();

  private final Varint32FW nameLenRO = new Varint32FW();

  private final OctetsFW nameRO = new OctetsFW();

  private final Varint32FW valueLenRO = new Varint32FW();

  private OctetsFW valueRO = new OctetsFW();

  public GrpcTypeFW type() {
    return typeRO;
  }

  public int nameLen() {
    return nameLenRO.value();
  }

  public OctetsFW name() {
    return nameRO;
  }

  public int valueLen() {
    return valueLenRO.value();
  }

  public OctetsFW value() {
    return valueLen() == -1 ? null : valueRO;
  }

  @Override
  public GrpcMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    typeRO.wrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit);
    nameLenRO.wrap(buffer, typeRO.limit() + FIELD_OFFSET_NAME_LEN, maxLimit);
    nameRO.wrap(buffer, nameLenRO.limit() + FIELD_OFFSET_NAME, nameLenRO.limit() + FIELD_OFFSET_NAME + (int) nameLen());
    valueLenRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUE_LEN, maxLimit);
    valueRO.wrap(buffer, valueLenRO.limit() + FIELD_OFFSET_VALUE, valueLenRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLen() == -1 ? 0 : (int) valueLen()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public GrpcMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == typeRO.tryWrap(buffer, offset + FIELD_OFFSET_TYPE, maxLimit)) {
      return null;
    }
    if (null == nameLenRO.tryWrap(buffer, typeRO.limit() + FIELD_OFFSET_NAME_LEN, maxLimit)) {
      return null;
    }
    int limit;
    limit = nameLenRO.limit() + FIELD_OFFSET_NAME + (int) nameLen();
    if (limit > maxLimit || null == nameRO.tryWrap(buffer, nameLenRO.limit() + FIELD_OFFSET_NAME, limit)) {
      return null;
    }
    if (null == valueLenRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_VALUE_LEN, maxLimit)) {
      return null;
    }
    limit = valueLenRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLen() == -1 ? 0 : (int) valueLen()) ;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, valueLenRO.limit() + FIELD_OFFSET_VALUE, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueRO.limit();
  }

  @Override
  public String toString() {
    return String.format("GRPC_METADATA [type=%s, nameLen=%s, name=%s, valueLen=%s, value=%s]", type(), nameLen(), name(), valueLen(), value());
  }

  public static final class Builder extends Flyweight.Builder<GrpcMetadataFW> {
    private static final int INDEX_TYPE = 0;

    private static final int INDEX_NAME_LEN = 1;

    public static final int DEFAULT_NAME_LEN = 0;

    private static final int INDEX_NAME = 2;

    private static final int INDEX_VALUE_LEN = 3;

    public static final int DEFAULT_VALUE_LEN = 0;

    private static final int INDEX_VALUE = 4;

    private static final int FIELD_COUNT = 5;

    private final GrpcTypeFW.Builder typeRW = new GrpcTypeFW.Builder();

    private int dynamicValueNameLen;

    private final Varint32FW.Builder nameLenRW = new Varint32FW.Builder();

    private final OctetsFW.Builder nameRW = new OctetsFW.Builder();

    private int dynamicValueValueLen;

    private final Varint32FW.Builder valueLenRW = new Varint32FW.Builder();

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new GrpcMetadataFW());
    }

    public Builder type(Consumer<GrpcTypeFW.Builder> mutator) {
      assert lastFieldSet == INDEX_TYPE - 1;
      GrpcTypeFW.Builder typeRW = this.typeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(typeRW);
      limit(typeRW.build().limit());
      lastFieldSet = INDEX_TYPE;
      return this;
    }

    public Builder type(GrpcTypeFW field) {
      assert lastFieldSet == INDEX_TYPE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TYPE;
      return this;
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

    public Builder valueLen(int value) {
      assert lastFieldSet == INDEX_VALUE_LEN - 1;
      Varint32FW.Builder valueLenRW = this.valueLenRW.wrap(buffer(), limit(), maxLimit());
      valueLenRW.set(value);
      dynamicValueValueLen = value;
      limit(valueLenRW.build().limit());
      lastFieldSet = INDEX_VALUE_LEN;
      return this;
    }

    public Builder valueLen(Varint32FW field) {
      assert lastFieldSet == INDEX_VALUE_LEN - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VALUE_LEN;
      return this;
    }

    private OctetsFW.Builder value() {
      if (lastFieldSet < INDEX_VALUE_LEN) {
        valueLen(DEFAULT_VALUE_LEN);
      }
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder valueRW = value();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        valueRW.set(value);
        newLimit = valueRW.build().limit();
        size$ = newLimit - limit();
      }
      if (size$ != dynamicValueValueLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLen, "valueLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueValueLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLen, "valueLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueValueLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLen, "valueLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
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
    public Builder set(GrpcMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public GrpcMetadataFW build() {
      if (lastFieldSet < INDEX_VALUE) {
        valueLen(-1);
        lastFieldSet = INDEX_VALUE;
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
