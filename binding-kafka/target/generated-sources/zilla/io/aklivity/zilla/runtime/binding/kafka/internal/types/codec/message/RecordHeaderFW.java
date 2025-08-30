// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.message;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Varint32FW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class RecordHeaderFW extends Flyweight {
  public static final int FIELD_OFFSET_LENGTH = 0;

  public static final int FIELD_OFFSET_ATTRIBUTES = 0;

  private static final int FIELD_SIZE_ATTRIBUTES = 1;

  public static final int FIELD_OFFSET_TIMESTAMP_DELTA = FIELD_OFFSET_ATTRIBUTES + FIELD_SIZE_ATTRIBUTES;

  public static final int FIELD_OFFSET_OFFSET_DELTA = 0;

  public static final int FIELD_OFFSET_KEY_LENGTH = 0;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_VALUE_LENGTH = 0;

  private final Varint32FW lengthRO = new Varint32FW();

  private final Varint32FW timestampDeltaRO = new Varint32FW();

  private final Varint32FW offsetDeltaRO = new Varint32FW();

  private final Varint32FW keyLengthRO = new Varint32FW();

  private OctetsFW keyRO = new OctetsFW();

  private final Varint32FW valueLengthRO = new Varint32FW();

  public int length() {
    return lengthRO.value();
  }

  public byte attributes() {
    return buffer().getByte(lengthRO.limit() + FIELD_OFFSET_ATTRIBUTES);
  }

  public int timestampDelta() {
    return timestampDeltaRO.value();
  }

  public int offsetDelta() {
    return offsetDeltaRO.value();
  }

  public int keyLength() {
    return keyLengthRO.value();
  }

  public OctetsFW key() {
    return keyLength() == -1 ? null : keyRO;
  }

  public int valueLength() {
    return valueLengthRO.value();
  }

  @Override
  public RecordHeaderFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    lengthRO.wrap(buffer, offset + FIELD_OFFSET_LENGTH, maxLimit);
    timestampDeltaRO.wrap(buffer, lengthRO.limit() + FIELD_OFFSET_TIMESTAMP_DELTA, maxLimit);
    offsetDeltaRO.wrap(buffer, timestampDeltaRO.limit() + FIELD_OFFSET_OFFSET_DELTA, maxLimit);
    keyLengthRO.wrap(buffer, offsetDeltaRO.limit() + FIELD_OFFSET_KEY_LENGTH, maxLimit);
    keyRO.wrap(buffer, keyLengthRO.limit() + FIELD_OFFSET_KEY, keyLengthRO.limit() + FIELD_OFFSET_KEY + ((int) keyLength() == -1 ? 0 : (int) keyLength()));
    valueLengthRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE_LENGTH, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public RecordHeaderFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == lengthRO.tryWrap(buffer, offset + FIELD_OFFSET_LENGTH, maxLimit)) {
      return null;
    }
    if (null == timestampDeltaRO.tryWrap(buffer, lengthRO.limit() + FIELD_OFFSET_TIMESTAMP_DELTA, maxLimit)) {
      return null;
    }
    if (null == offsetDeltaRO.tryWrap(buffer, timestampDeltaRO.limit() + FIELD_OFFSET_OFFSET_DELTA, maxLimit)) {
      return null;
    }
    if (null == keyLengthRO.tryWrap(buffer, offsetDeltaRO.limit() + FIELD_OFFSET_KEY_LENGTH, maxLimit)) {
      return null;
    }
    int limit;
    limit = keyLengthRO.limit() + FIELD_OFFSET_KEY + ((int) keyLength() == -1 ? 0 : (int) keyLength()) ;
    if (limit > maxLimit || null == keyRO.tryWrap(buffer, keyLengthRO.limit() + FIELD_OFFSET_KEY, limit)) {
      return null;
    }
    if (null == valueLengthRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_VALUE_LENGTH, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueLengthRO.limit();
  }

  @Override
  public String toString() {
    return String.format("RECORD_HEADER [length=%s, attributes=%d, timestampDelta=%s, offsetDelta=%s, keyLength=%s, key=%s, valueLength=%s]", length(), attributes(), timestampDelta(), offsetDelta(), keyLength(), key(), valueLength());
  }

  public static final class Builder extends Flyweight.Builder<RecordHeaderFW> {
    private static final int INDEX_LENGTH = 0;

    private static final int INDEX_ATTRIBUTES = 1;

    private static final int INDEX_TIMESTAMP_DELTA = 2;

    private static final int INDEX_OFFSET_DELTA = 3;

    private static final int INDEX_KEY_LENGTH = 4;

    public static final int DEFAULT_KEY_LENGTH = 0;

    private static final int INDEX_KEY = 5;

    private static final int INDEX_VALUE_LENGTH = 6;

    private static final int FIELD_COUNT = 7;

    private final Varint32FW.Builder lengthRW = new Varint32FW.Builder();

    private final Varint32FW.Builder timestampDeltaRW = new Varint32FW.Builder();

    private final Varint32FW.Builder offsetDeltaRW = new Varint32FW.Builder();

    private int dynamicValueKeyLength;

    private final Varint32FW.Builder keyLengthRW = new Varint32FW.Builder();

    private final OctetsFW.Builder keyRW = new OctetsFW.Builder();

    private final Varint32FW.Builder valueLengthRW = new Varint32FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new RecordHeaderFW());
    }

    public Builder length(int value) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      Varint32FW.Builder lengthRW = this.lengthRW.wrap(buffer(), limit(), maxLimit());
      lengthRW.set(value);
      limit(lengthRW.build().limit());
      lastFieldSet = INDEX_LENGTH;
      return this;
    }

    public Builder length(Varint32FW field) {
      assert lastFieldSet == INDEX_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_LENGTH;
      return this;
    }

    public Builder attributes(byte value) {
      assert lastFieldSet == INDEX_ATTRIBUTES - 1;
      int newLimit = limit() + FIELD_SIZE_ATTRIBUTES;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), value);
      lastFieldSet = INDEX_ATTRIBUTES;
      limit(newLimit);
      return this;
    }

    public Builder timestampDelta(int value) {
      assert lastFieldSet == INDEX_TIMESTAMP_DELTA - 1;
      Varint32FW.Builder timestampDeltaRW = this.timestampDeltaRW.wrap(buffer(), limit(), maxLimit());
      timestampDeltaRW.set(value);
      limit(timestampDeltaRW.build().limit());
      lastFieldSet = INDEX_TIMESTAMP_DELTA;
      return this;
    }

    public Builder timestampDelta(Varint32FW field) {
      assert lastFieldSet == INDEX_TIMESTAMP_DELTA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TIMESTAMP_DELTA;
      return this;
    }

    public Builder offsetDelta(int value) {
      assert lastFieldSet == INDEX_OFFSET_DELTA - 1;
      Varint32FW.Builder offsetDeltaRW = this.offsetDeltaRW.wrap(buffer(), limit(), maxLimit());
      offsetDeltaRW.set(value);
      limit(offsetDeltaRW.build().limit());
      lastFieldSet = INDEX_OFFSET_DELTA;
      return this;
    }

    public Builder offsetDelta(Varint32FW field) {
      assert lastFieldSet == INDEX_OFFSET_DELTA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_OFFSET_DELTA;
      return this;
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
        size$ = -1;
        newLimit = limit();
      } else {
        keyRW.set(value);
        newLimit = keyRW.build().limit();
        size$ = newLimit - limit();
      }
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
      if (lastFieldSet < INDEX_KEY) {
        keyLength(-1);
        lastFieldSet = INDEX_KEY;
      }
      assert lastFieldSet == INDEX_VALUE_LENGTH - 1;
      Varint32FW.Builder valueLengthRW = this.valueLengthRW.wrap(buffer(), limit(), maxLimit());
      valueLengthRW.set(value);
      limit(valueLengthRW.build().limit());
      lastFieldSet = INDEX_VALUE_LENGTH;
      return this;
    }

    public Builder valueLength(Varint32FW field) {
      if (lastFieldSet < INDEX_KEY) {
        keyLength(-1);
        lastFieldSet = INDEX_KEY;
      }
      assert lastFieldSet == INDEX_VALUE_LENGTH - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_VALUE_LENGTH;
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
    public Builder set(RecordHeaderFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public RecordHeaderFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
