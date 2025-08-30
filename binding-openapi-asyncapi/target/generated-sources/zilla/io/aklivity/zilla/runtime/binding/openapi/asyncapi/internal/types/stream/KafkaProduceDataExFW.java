// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaAckMode;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaAckModeFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaHeaderFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaProduceDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_DEFERRED = 0;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_TIMESTAMP = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  private static final int FIELD_SIZE_TIMESTAMP = 8;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_TIMESTAMP + FIELD_SIZE_TIMESTAMP;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  public static final int FIELD_OFFSET_SEQUENCE = FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;

  private static final int FIELD_SIZE_SEQUENCE = 4;

  public static final int FIELD_OFFSET_CRC32C = FIELD_OFFSET_SEQUENCE + FIELD_SIZE_SEQUENCE;

  private static final int FIELD_SIZE_CRC32C = 4;

  public static final int FIELD_OFFSET_ACK_MODE = FIELD_OFFSET_CRC32C + FIELD_SIZE_CRC32C;

  public static final int FIELD_OFFSET_KEY = 0;

  public static final int FIELD_OFFSET_HEADERS = 0;

  private KafkaAckModeFW ackModeRO = new KafkaAckModeFW();

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  private final Array32FW<KafkaHeaderFW> headersRO = new Array32FW<KafkaHeaderFW>(new KafkaHeaderFW());

  public int deferred() {
    return buffer().getInt(offset() + FIELD_OFFSET_DEFERRED);
  }

  public long timestamp() {
    return buffer().getLong(offset() + FIELD_OFFSET_TIMESTAMP);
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

  public long crc32c() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_CRC32C) & 0xFFFF_FFFFL);
  }

  public KafkaAckModeFW ackMode() {
    return ackModeRO;
  }

  public KafkaKeyFW key() {
    return keyRO;
  }

  public Array32FW<KafkaHeaderFW> headers() {
    return headersRO;
  }

  @Override
  public KafkaProduceDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    ackModeRO.wrap(buffer, offset + FIELD_OFFSET_ACK_MODE, maxLimit);
    keyRO.wrap(buffer, ackModeRO.limit() + FIELD_OFFSET_KEY, maxLimit);
    headersRO.wrap(buffer, keyRO.limit() + FIELD_OFFSET_HEADERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaProduceDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == ackModeRO.tryWrap(buffer, offset + FIELD_OFFSET_ACK_MODE, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, ackModeRO.limit() + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (null == headersRO.tryWrap(buffer, keyRO.limit() + FIELD_OFFSET_HEADERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return headersRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_PRODUCE_DATA_EX [deferred=%d, timestamp=%d, producerId=%d, producerEpoch=%d, sequence=%d, crc32c=%d, ackMode=%s, key=%s, headers=%s]", deferred(), timestamp(), producerId(), producerEpoch(), sequence(), crc32c(), ackMode(), key(), headers());
  }

  public static final class Builder extends Flyweight.Builder<KafkaProduceDataExFW> {
    private static final int INDEX_DEFERRED = 0;

    public static final int DEFAULT_DEFERRED = 0;

    private static final int INDEX_TIMESTAMP = 1;

    public static final long DEFAULT_TIMESTAMP = 0;

    private static final int INDEX_PRODUCER_ID = 2;

    public static final long DEFAULT_PRODUCER_ID = -1;

    private static final int INDEX_PRODUCER_EPOCH = 3;

    public static final short DEFAULT_PRODUCER_EPOCH = -1;

    private static final int INDEX_SEQUENCE = 4;

    public static final int DEFAULT_SEQUENCE = -1;

    private static final int INDEX_CRC32C = 5;

    public static final long DEFAULT_CRC32C = 0;

    private static final int INDEX_ACK_MODE = 6;

    public static final KafkaAckMode DEFAULT_ACK_MODE = KafkaAckMode.IN_SYNC_REPLICAS;

    private static final int INDEX_KEY = 7;

    private static final int INDEX_HEADERS = 8;

    private static final int FIELD_COUNT = 9;

    private final KafkaAckModeFW.Builder ackModeRW = new KafkaAckModeFW.Builder();

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private final Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = new Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>(new KafkaHeaderFW.Builder(), new KafkaHeaderFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaProduceDataExFW());
    }

    public Builder deferred(int value) {
      assert lastFieldSet == INDEX_DEFERRED - 1;
      int newLimit = limit() + FIELD_SIZE_DEFERRED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DEFERRED;
      limit(newLimit);
      return this;
    }

    public Builder timestamp(long value) {
      if (lastFieldSet < INDEX_DEFERRED) {
        deferred(DEFAULT_DEFERRED);
      }
      assert lastFieldSet == INDEX_TIMESTAMP - 1;
      int newLimit = limit() + FIELD_SIZE_TIMESTAMP;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMESTAMP;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_TIMESTAMP) {
        timestamp(DEFAULT_TIMESTAMP);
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

    public Builder crc32c(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"crc32c\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"crc32c\"", value));
      }
      if (lastFieldSet < INDEX_SEQUENCE) {
        sequence(DEFAULT_SEQUENCE);
      }
      assert lastFieldSet == INDEX_CRC32C - 1;
      int newLimit = limit() + FIELD_SIZE_CRC32C;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      lastFieldSet = INDEX_CRC32C;
      limit(newLimit);
      return this;
    }

    public Builder ackMode(Consumer<KafkaAckModeFW.Builder> mutator) {
      if (lastFieldSet < INDEX_CRC32C) {
        crc32c(DEFAULT_CRC32C);
      }
      assert lastFieldSet == INDEX_ACK_MODE - 1;
      KafkaAckModeFW.Builder ackModeRW = this.ackModeRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(ackModeRW);
      limit(ackModeRW.build().limit());
      lastFieldSet = INDEX_ACK_MODE;
      return this;
    }

    public Builder ackMode(KafkaAckModeFW field) {
      if (lastFieldSet < INDEX_CRC32C) {
        crc32c(DEFAULT_CRC32C);
      }
      assert lastFieldSet == INDEX_ACK_MODE - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ACK_MODE;
      return this;
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(b -> b.set(DEFAULT_ACK_MODE));
      }
      assert lastFieldSet == INDEX_KEY - 1;
      KafkaKeyFW.Builder keyRW = this.keyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(keyRW);
      limit(keyRW.build().limit());
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      if (lastFieldSet < INDEX_ACK_MODE) {
        ackMode(b -> b.set(DEFAULT_ACK_MODE));
      }
      assert lastFieldSet == INDEX_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder headers(
        Consumer<Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW>> mutator) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == INDEX_HEADERS - 1;
      Array32FW.Builder<KafkaHeaderFW.Builder, KafkaHeaderFW> headersRW = this.headersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(headersRW);
      limit(headersRW.build().limit());
      lastFieldSet = INDEX_HEADERS;
      return this;
    }

    public Builder headers(Array32FW<KafkaHeaderFW> field) {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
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
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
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
    public Builder set(KafkaProduceDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaProduceDataExFW build() {
      if (lastFieldSet < INDEX_HEADERS) {
        headers(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
