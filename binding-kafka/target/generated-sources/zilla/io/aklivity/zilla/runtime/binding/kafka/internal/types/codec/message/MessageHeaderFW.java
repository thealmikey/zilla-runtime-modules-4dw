// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.message;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varint32FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MessageHeaderFW extends Flyweight {
  public static final int FIELD_OFFSET_KEY_LENGTH = 0;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_VALUE_LENGTH = 0;

  public static final int FIELD_OFFSET_VALUE = 0;

  private final Varint32FW keyLengthRO = new Varint32FW();

  private final OctetsFW keyRO = new OctetsFW();

  private final Varint32FW valueLengthRO = new Varint32FW();

  private OctetsFW valueRO = new OctetsFW();

  public int keyLength() {
    return keyLengthRO.value();
  }

  public OctetsFW key() {
    return keyRO;
  }

  public int valueLength() {
    return valueLengthRO.value();
  }

  public OctetsFW value() {
    return valueLength() == -1 ? null : valueRO;
  }

  @Override
  public MessageHeaderFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    keyLengthRO.wrap(buffer, offset + FIELD_OFFSET_KEY_LENGTH, maxLimit);
    keyRO.wrap(buffer, keyLengthRO.limit() + FIELD_OFFSET_KEY, keyLengthRO.limit() + FIELD_OFFSET_KEY + (int) keyLength());
    valueLengthRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE_LENGTH, maxLimit);
    valueRO.wrap(buffer, valueLengthRO.limit() + FIELD_OFFSET_VALUE, valueLengthRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MessageHeaderFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == keyLengthRO.tryWrap(buffer, offset + FIELD_OFFSET_KEY_LENGTH, maxLimit)) {
      return null;
    }
    int limit;
    limit = keyLengthRO.limit() + FIELD_OFFSET_KEY + (int) keyLength();
    if (limit > maxLimit || null == keyRO.tryWrap(buffer, keyLengthRO.limit() + FIELD_OFFSET_KEY, limit)) {
      return null;
    }
    if (null == valueLengthRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE_LENGTH, maxLimit)) {
      return null;
    }
    limit = valueLengthRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength()) ;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, valueLengthRO.limit() + FIELD_OFFSET_VALUE, limit)) {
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
    return String.format("MESSAGE_HEADER [keyLength=%s, key=%s, valueLength=%s, value=%s]", keyLength(), key(), valueLength(), value());
  }

  public static final class Builder extends Flyweight.Builder<MessageHeaderFW> {
    private static final int INDEX_KEY_LENGTH = 0;

    public static final int DEFAULT_KEY_LENGTH = 0;

    private static final int INDEX_KEY = 1;

    private static final int INDEX_VALUE_LENGTH = 2;

    public static final int DEFAULT_VALUE_LENGTH = 0;

    private static final int INDEX_VALUE = 3;

    private static final int FIELD_COUNT = 4;

    private int dynamicValueKeyLength;

    private final Varint32FW.Builder keyLengthRW = new Varint32FW.Builder();

    private final OctetsFW.Builder keyRW = new OctetsFW.Builder();

    private int dynamicValueValueLength;

    private final Varint32FW.Builder valueLengthRW = new Varint32FW.Builder();

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MessageHeaderFW());
    }

    public Builder keyLength(int value) {
      assert lastFieldSet == INDEX_KEY_LENGTH - 1;
      Varint32FW.Builder keyLengthRW = this.keyLengthRW.wrap(buffer(), limit(), maxLimit());
      keyLengthRW.set(value);
      dynamicValueKeyLength = value;
      limit(keyLengthRW.build().limit());
      lastFieldSet = INDEX_KEY_LENGTH;
      return this;
    }

    public Builder keyLength(Varint32FW field) {
      assert lastFieldSet == INDEX_KEY_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY_LENGTH;
      return this;
    }

    private OctetsFW.Builder key() {
      if (lastFieldSet < INDEX_KEY_LENGTH) {
        keyLength(DEFAULT_KEY_LENGTH);
      }
      assert lastFieldSet == INDEX_KEY - 1;
      return keyRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder key(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder keyRW = key();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"key\" that does not default to null");
      }
      keyRW.set(value);
      newLimit = keyRW.build().limit();
      size$ = newLimit - limit();
      if (size$ != dynamicValueKeyLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"key\", does not match value %d set in %s", size$, dynamicValueKeyLength, "keyLength"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder keyRW = key();
      mutator.accept(keyRW);
      int newLimit = keyRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueKeyLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"key\", does not match value %d set in %s", size$, dynamicValueKeyLength, "keyLength"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder keyRW = key();
      keyRW.set(buffer, offset, length);
      int newLimit = keyRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueKeyLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"key\", does not match value %d set in %s", size$, dynamicValueKeyLength, "keyLength"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder valueLength(int value) {
      assert lastFieldSet == INDEX_VALUE_LENGTH - 1;
      Varint32FW.Builder valueLengthRW = this.valueLengthRW.wrap(buffer(), limit(), maxLimit());
      valueLengthRW.set(value);
      dynamicValueValueLength = value;
      limit(valueLengthRW.build().limit());
      lastFieldSet = INDEX_VALUE_LENGTH;
      return this;
    }

    public Builder valueLength(Varint32FW field) {
      assert lastFieldSet == INDEX_VALUE_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VALUE_LENGTH;
      return this;
    }

    private OctetsFW.Builder value() {
      if (lastFieldSet < INDEX_VALUE_LENGTH) {
        valueLength(DEFAULT_VALUE_LENGTH);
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
      if (size$ != dynamicValueValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLength, "valueLength"));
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
      if (size$ != dynamicValueValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLength, "valueLength"));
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
      if (size$ != dynamicValueValueLength) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"value\", does not match value %d set in %s", size$, dynamicValueValueLength, "valueLength"));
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
    public Builder set(MessageHeaderFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MessageHeaderFW build() {
      if (lastFieldSet < INDEX_VALUE) {
        valueLength(-1);
        lastFieldSet = INDEX_VALUE;
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
