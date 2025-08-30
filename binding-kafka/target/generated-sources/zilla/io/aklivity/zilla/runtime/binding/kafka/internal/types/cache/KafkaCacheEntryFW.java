// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.cache;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.KafkaHeaderFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaCacheEntryFW extends Flyweight {
  public static final int FIELD_OFFSET_OFFSET = 0;

  private static final int FIELD_SIZE_OFFSET = 8;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_OFFSET + FIELD_SIZE_OFFSET;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_OWNER_ID = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  private static final int FIELD_SIZE_OWNER_ID = 8;

  public static final int FIELD_OFFSET_ACKNOWLEDGE = FIELD_OFFSET_OWNER_ID + FIELD_SIZE_OWNER_ID;

  private static final int FIELD_SIZE_ACKNOWLEDGE = 8;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_ACKNOWLEDGE + FIELD_SIZE_ACKNOWLEDGE;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public static final int FIELD_OFFSET_SEQUENCE = FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;

  private static final int FIELD_SIZE_SEQUENCE = 4;

  public static final int FIELD_OFFSET_ANCESTOR = FIELD_OFFSET_SEQUENCE + FIELD_SIZE_SEQUENCE;

  private static final int FIELD_SIZE_ANCESTOR = 8;

  public static final int FIELD_OFFSET_DESCENDANT = FIELD_OFFSET_ANCESTOR + FIELD_SIZE_ANCESTOR;

  private static final int FIELD_SIZE_DESCENDANT = 8;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_DESCENDANT + FIELD_SIZE_DESCENDANT;

  private static final int FIELD_SIZE_FLAGS = 4;

  public static final int FIELD_OFFSET_CONVERTED_POSITION = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_CONVERTED_POSITION = 4;

  public static final int FIELD_OFFSET_DELTA_POSITION = FIELD_OFFSET_CONVERTED_POSITION + FIELD_SIZE_CONVERTED_POSITION;

  private static final int FIELD_SIZE_DELTA_POSITION = 4;

  public static final int FIELD_OFFSET_ACK_MODE = FIELD_OFFSET_DELTA_POSITION + FIELD_SIZE_DELTA_POSITION;

  private static final int FIELD_SIZE_ACK_MODE = 2;

  public static final int FIELD_OFFSET_PADDED_KEY = FIELD_OFFSET_ACK_MODE + FIELD_SIZE_ACK_MODE;

  public static final int FIELD_OFFSET_VALUE_LEN = 0;

  private static final int FIELD_SIZE_VALUE_LEN = 4;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_VALUE_LEN + FIELD_SIZE_VALUE_LEN;

  public static final int FIELD_OFFSET_HEADERS = 0;

  public static final int FIELD_OFFSET_TRAILERS = 0;

  public static final int FIELD_OFFSET_PADDING_LEN = 0;

  private static final int FIELD_SIZE_PADDING_LEN = 4;

  public static final int FIELD_OFFSET_PADDING = FIELD_OFFSET_PADDING_LEN + FIELD_SIZE_PADDING_LEN;

  private final KafkaCachePaddedKeyFW paddedKeyRO = new KafkaCachePaddedKeyFW();

  private OctetsFW valueRO = new OctetsFW();

  private final Array32FW<KafkaHeaderFW> headersRO = new Array32FW<KafkaHeaderFW>(new KafkaHeaderFW());

  private final Array32FW<KafkaHeaderFW> trailersRO = new Array32FW<KafkaHeaderFW>(new KafkaHeaderFW());

  private final OctetsFW paddingRO = new OctetsFW();

  public long offset$() {
    return buffer().getLong(offset() + FIELD_OFFSET_OFFSET);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
  }

  public long ownerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_OWNER_ID);
  }

  public long acknowledge() {
    return buffer().getLong(offset() + FIELD_OFFSET_ACKNOWLEDGE);
  }

  public long producerId() {
    return buffer().getLong(offset() + FIELD_OFFSET_PRODUCER_ID);
  }

  public short producerEpoch() {
    return buffer().getShort(offset() + FIELD_OFFSET_PRODUCER_EPOCH);
  }

  public int sequence() {
    return buffer().getInt(offset() + FIELD_OFFSET_SEQUENCE);
  }

  public long ancestor() {
    return buffer().getLong(offset() + FIELD_OFFSET_ANCESTOR);
  }

  public long descendant() {
    return buffer().getLong(offset() + FIELD_OFFSET_DESCENDANT);
  }

  public int flags() {
    return buffer().getInt(offset() + FIELD_OFFSET_FLAGS);
  }

  public int convertedPosition() {
    return buffer().getInt(offset() + FIELD_OFFSET_CONVERTED_POSITION);
  }

  public int deltaPosition() {
    return buffer().getInt(offset() + FIELD_OFFSET_DELTA_POSITION);
  }

  public short ackMode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ACK_MODE);
  }

  public KafkaCachePaddedKeyFW paddedKey() {
    return paddedKeyRO;
  }

  public int valueLen() {
    return buffer().getInt(paddedKeyRO.limit() + FIELD_OFFSET_VALUE_LEN);
  }

  public OctetsFW value() {
    return valueLen() == -1 ? null : valueRO;
  }

  public Array32FW<KafkaHeaderFW> headers() {
    return headersRO;
  }

  public Array32FW<KafkaHeaderFW> trailers() {
    return trailersRO;
  }

  public long paddingLen() {
    return (long)(buffer().getInt(trailersRO.limit() + FIELD_OFFSET_PADDING_LEN) & 0xFFFF_FFFFL);
  }

  public OctetsFW padding() {
    return paddingRO;
  }

  @Override
  public KafkaCacheEntryFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    paddedKeyRO.wrap(buffer, offset + FIELD_OFFSET_PADDED_KEY, maxLimit);
    valueRO.wrap(buffer, paddedKeyRO.limit() + FIELD_OFFSET_VALUE, paddedKeyRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLen() == -1 ? 0 : (int) valueLen()));
    headersRO.wrap(buffer, valueRO.limit() + FIELD_OFFSET_HEADERS, maxLimit);
    trailersRO.wrap(buffer, headersRO.limit() + FIELD_OFFSET_TRAILERS, maxLimit);
    paddingRO.wrap(buffer, trailersRO.limit() + FIELD_OFFSET_PADDING, trailersRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaCacheEntryFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == paddedKeyRO.tryWrap(buffer, offset + FIELD_OFFSET_PADDED_KEY, maxLimit)) {
      return null;
    }
    int limit;
    limit = paddedKeyRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLen() == -1 ? 0 : (int) valueLen()) ;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, paddedKeyRO.limit() + FIELD_OFFSET_VALUE, limit)) {
      return null;
    }
    if (null == headersRO.tryWrap(buffer, valueRO.limit() + FIELD_OFFSET_HEADERS, maxLimit)) {
      return null;
    }
    if (null == trailersRO.tryWrap(buffer, headersRO.limit() + FIELD_OFFSET_TRAILERS, maxLimit)) {
      return null;
    }
    limit = trailersRO.limit() + FIELD_OFFSET_PADDING + (int) paddingLen();
    if (limit > maxLimit || null == paddingRO.tryWrap(buffer, trailersRO.limit() + FIELD_OFFSET_PADDING, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return paddingRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_CACHE_ENTRY [offset=%d, timestamp=%d, ownerId=%d, acknowledge=%d, producerId=%d, producerEpoch=%d, sequence=%d, ancestor=%d, descendant=%d, flags=%d, convertedPosition=%d, deltaPosition=%d, ackMode=%d, paddedKey=%s, valueLen=%d, value=%s, headers=%s, trailers=%s, paddingLen=%d, padding=%s]", offset(), timestamp(), ownerId(), acknowledge(), producerId(), producerEpoch(), sequence(), ancestor(), descendant(), flags(), convertedPosition(), deltaPosition(), ackMode(), paddedKey(), valueLen(), value(), headers(), trailers(), paddingLen(), padding());
  }

  public static final class Builder extends Flyweight.Builder<KafkaCacheEntryFW> {
    private static final int INDEX_OFFSET = 0;

    private static final int INDEX_TIMESTAMP = 1;

    private static final int INDEX_OWNER_ID = 2;

    private static final int INDEX_ACKNOWLEDGE = 3;

    public static final long DEFAULT_ACKNOWLEDGE = 0;

    private static final int INDEX_PRODUCER_ID = 4;

    public static final long DEFAULT_PRODUCER_ID = -1;

    private static final int INDEX_PRODUCER_EPOCH = 5;

    public static final short DEFAULT_PRODUCER_EPOCH = -1;

    private static final int INDEX_SEQUENCE = 6;

    public static final int DEFAULT_SEQUENCE = -1;

    private static final int INDEX_ANCESTOR = 7;

    private static final int INDEX_DESCENDANT = 8;

    private static final int INDEX_FLAGS = 9;

    public static final int DEFAULT_FLAGS = 0;

    private static final int INDEX_CONVERTED_POSITION = 10;

    public static final int DEFAULT_CONVERTED_POSITION = -1;

    private static final int INDEX_DELTA_POSITION = 11;

    public static final int DEFAULT_DELTA_POSITION = -1;

    private static final int INDEX_ACK_MODE = 12;

    public static final short DEFAULT_ACK_MODE = -1;

    private static final int INDEX_PADDED_KEY = 13;

    public static final int DEFAULT_VALUE_LEN = 0;

    private static final int INDEX_VALUE = 14;

    private static final int INDEX_HEADERS = 15;

    private static final int INDEX_TRAILERS = 16;

    public static final long DEFAULT_PADDING_LEN = 0;

    private static final int INDEX_PADDING = 17;

    private static final int FIELD_COUNT = 18;

    private final KafkaCachePaddedKeyFW.Builder paddedKeyRW = new KafkaCachePaddedKeyFW.Builder();

    private int dynamicOffsetValueLen;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private final Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = new Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>(new KafkaHeaderFW.Builder(), new KafkaHeaderFW());

    private final Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> trailersRW = new Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>(new KafkaHeaderFW.Builder(), new KafkaHeaderFW());

    private int dynamicOffsetPaddingLen;

    private final OctetsFW.Builder paddingRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaCacheEntryFW());
    }

    public Builder offset$(long value) {
      assert lastFieldSet == INDEX_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder timestamp(long value) {
      assert lastFieldSet == INDEX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder ownerId(long value) {
      assert lastFieldSet == INDEX_OWNER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_OWNER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_OWNER_ID;
      limit(newLimit);
      return this;
    }

    public Builder acknowledge(long value) {
      assert lastFieldSet == INDEX_ACKNOWLEDGE - 1;
      int newLimit = limit() + FIELD_SIZE_ACKNOWLEDGE;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ACKNOWLEDGE;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_ACKNOWLEDGE) {
        acknowledge(DEFAULT_ACKNOWLEDGE);
      }
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      if (lastFieldSet < INDEX_PRODUCER_ID) {
        producerId(DEFAULT_PRODUCER_ID);
      }
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
      limit(newLimit);
      return this;
    }

    public Builder sequence(int value) {
      if (lastFieldSet < INDEX_PRODUCER_EPOCH) {
        producerEpoch(DEFAULT_PRODUCER_EPOCH);
      }
      assert lastFieldSet == INDEX_SEQUENCE - 1;
      int newLimit = limit() + FIELD_SIZE_SEQUENCE;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_SEQUENCE;
      limit(newLimit);
      return this;
    }

    public Builder ancestor(long value) {
      if (lastFieldSet < INDEX_SEQUENCE) {
        sequence(DEFAULT_SEQUENCE);
      }
      assert lastFieldSet == INDEX_ANCESTOR - 1;
      int newLimit = limit() + FIELD_SIZE_ANCESTOR;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_ANCESTOR;
      limit(newLimit);
      return this;
    }

    public Builder descendant(long value) {
      assert lastFieldSet == INDEX_DESCENDANT - 1;
      int newLimit = limit() + FIELD_SIZE_DESCENDANT;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_DESCENDANT;
      limit(newLimit);
      return this;
    }

    public Builder flags(int value) {
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder convertedPosition(int value) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_CONVERTED_POSITION - 1;
      int newLimit = limit() + FIELD_SIZE_CONVERTED_POSITION;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_CONVERTED_POSITION;
      limit(newLimit);
      return this;
    }

    public Builder deltaPosition(int value) {
      if (lastFieldSet < INDEX_CONVERTED_POSITION) {
        convertedPosition(DEFAULT_CONVERTED_POSITION);
      }
      assert lastFieldSet == INDEX_DELTA_POSITION - 1;
      int newLimit = limit() + FIELD_SIZE_DELTA_POSITION;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DELTA_POSITION;
      limit(newLimit);
      return this;
    }

    public Builder ackMode(short value) {
      if (lastFieldSet < INDEX_DELTA_POSITION) {
        deltaPosition(DEFAULT_DELTA_POSITION);
      }
      assert lastFieldSet == INDEX_ACK_MODE - 1;
      int newLimit = limit() + FIELD_SIZE_ACK_MODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value);
      lastFieldSet = INDEX_ACK_MODE;
      limit(newLimit);
      return this;
    }

    public Builder paddedKey(Consumer<KafkaCachePaddedKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(DEFAULT_ACK_MODE);
      }
      assert lastFieldSet == INDEX_PADDED_KEY - 1;
      KafkaCachePaddedKeyFW.Builder paddedKeyRW = this.paddedKeyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(paddedKeyRW);
      limit(paddedKeyRW.build().limit());
      lastFieldSet = INDEX_PADDED_KEY;
      return this;
    }

    public Builder paddedKey(KafkaCachePaddedKeyFW field) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(DEFAULT_ACK_MODE);
      }
      assert lastFieldSet == INDEX_PADDED_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PADDED_KEY;
      return this;
    }

    private Builder valueLen(int value) {
      if (lastFieldSet < INDEX_PADDED_KEY) {
        paddedKey(b -> { });
      }
      int newLimit = limit() + FIELD_SIZE_VALUE_LEN;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetValueLen = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      valueLen(DEFAULT_VALUE_LEN);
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
      limit(dynamicOffsetValueLen);
      valueLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLen);
      valueLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLen);
      valueLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder headers(
        Consumer<Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>> mutator) {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetValueLen);
        valueLen(-1);
        limit(limit);
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = this.headersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(headersRW);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headers(Array32FW<KafkaHeaderFW> field) {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetValueLen);
        valueLen(-1);
        limit(limit);
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headersItem(Consumer<KafkaHeaderFW.Builder> mutator) {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetValueLen);
        valueLen(-1);
        limit(limit);
      }
      assert lastFieldSet >= INDEX_HEADERS - 1;
      if (lastFieldSet < INDEX_HEADERS) {
        headersRW.wrap(buffer(), limit(), maxLimit());
      }
      headersRW.item(mutator);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder trailers(
        Consumer<Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>> mutator) {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == INDEX_TRAILERS - 1;
      Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> trailersRW = this.trailersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(trailersRW);
      limit(trailersRW.build().limit());
      lastFieldSet = INDEX_TRAILERS;
      return this;
    }

    public Builder trailers(Array32FW<KafkaHeaderFW> field) {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == INDEX_TRAILERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_TRAILERS;
      return this;
    }

    public Builder trailersItem(Consumer<KafkaHeaderFW.Builder> mutator) {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet >= INDEX_TRAILERS - 1;
      if (lastFieldSet < INDEX_TRAILERS) {
        trailersRW.wrap(buffer(), limit(), maxLimit());
      }
      trailersRW.item(mutator);
      limit(trailersRW.build().limit());
      lastFieldSet = INDEX_TRAILERS;
      return this;
    }

    private Builder paddingLen(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"paddingLen\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"paddingLen\"", value));
      }
      if (lastFieldSet < INDEX_TRAILERS) {
        trailers(b -> { });
      }
      int newLimit = limit() + FIELD_SIZE_PADDING_LEN;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      dynamicOffsetPaddingLen = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder padding() {
      paddingLen(DEFAULT_PADDING_LEN);
      assert lastFieldSet == INDEX_PADDING - 1;
      return paddingRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder padding(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder paddingRW = padding();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"padding\" that does not default to null");
      }
      paddingRW.set(value);
      newLimit = paddingRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    public Builder padding(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder paddingRW = padding();
      mutator.accept(paddingRW);
      int newLimit = paddingRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    public Builder padding(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder paddingRW = padding();
      paddingRW.set(buffer, offset, length);
      int newLimit = paddingRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPaddingLen);
      paddingLen(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PADDING;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetValueLen = -1;
      dynamicOffsetPaddingLen = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetValueLen = -1;
      dynamicOffsetPaddingLen = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(KafkaCacheEntryFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaCacheEntryFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
