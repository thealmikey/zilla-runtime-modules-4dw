// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class InitProducerIdRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_TRANSACTION = 0;

  public static final int FIELD_OFFSET_TRANSACTION_TIMEOUT_MS = 0;

  private static final int FIELD_SIZE_TRANSACTION_TIMEOUT_MS = 4;

  public static final int FIELD_OFFSET_PRODUCER_ID = FIELD_OFFSET_TRANSACTION_TIMEOUT_MS + FIELD_SIZE_TRANSACTION_TIMEOUT_MS;

  private static final int FIELD_SIZE_PRODUCER_ID = 8;

  public static final int FIELD_OFFSET_PRODUCER_EPOCH = FIELD_OFFSET_PRODUCER_ID + FIELD_SIZE_PRODUCER_ID;

  private static final int FIELD_SIZE_PRODUCER_EPOCH = 2;

  private String16FW transactionRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW transaction() {
    return transactionRO;
  }

  public int transactionTimeoutMs() {
    return buffer().getInt(transactionRO.limit() + FIELD_OFFSET_TRANSACTION_TIMEOUT_MS, ByteOrder.BIG_ENDIAN);
  }

  public long producerId() {
    return buffer().getLong(transactionRO.limit() + FIELD_OFFSET_PRODUCER_ID, ByteOrder.BIG_ENDIAN);
  }

  public short producerEpoch() {
    return buffer().getShort(transactionRO.limit() + FIELD_OFFSET_PRODUCER_EPOCH, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public InitProducerIdRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    transactionRO.wrap(buffer, offset + FIELD_OFFSET_TRANSACTION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public InitProducerIdRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == transactionRO.tryWrap(buffer, offset + FIELD_OFFSET_TRANSACTION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return transactionRO.limit() + FIELD_OFFSET_PRODUCER_EPOCH + FIELD_SIZE_PRODUCER_EPOCH;
  }

  @Override
  public String toString() {
    return String.format("INIT_PRODUCER_ID_REQUEST [transaction=%s, transactionTimeoutMs=%d, producerId=%d, producerEpoch=%d]", transactionRO.asString(), transactionTimeoutMs(), producerId(), producerEpoch());
  }

  public static final class Builder extends Flyweight.Builder<InitProducerIdRequestFW> {
    private static final int INDEX_TRANSACTION = 0;

    public static final String DEFAULT_TRANSACTION = null;

    private static final int INDEX_TRANSACTION_TIMEOUT_MS = 1;

    public static final int DEFAULT_TRANSACTION_TIMEOUT_MS = 60000;

    private static final int INDEX_PRODUCER_ID = 2;

    private static final int INDEX_PRODUCER_EPOCH = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder transactionRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new InitProducerIdRequestFW());
    }

    private String16FW.Builder transaction() {
      assert lastFieldSet == INDEX_TRANSACTION - 1;
      return transactionRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder transaction(String value) {
      String16FW.Builder transactionRW = transaction();
      transactionRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
    }

    public Builder transaction(String16FW value) {
      String16FW.Builder transactionRW = transaction();
      transactionRW.set(value);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
    }

    public Builder transaction(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder transactionRW = transaction();
      transactionRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TRANSACTION;
      limit(transactionRW.build().limit());
      return this;
    }

    public Builder transactionTimeoutMs(int value) {
      if (lastFieldSet < INDEX_TRANSACTION) {
        transaction((String) null);
      }
      assert lastFieldSet == INDEX_TRANSACTION_TIMEOUT_MS - 1;
      int newLimit = limit() + FIELD_SIZE_TRANSACTION_TIMEOUT_MS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TRANSACTION_TIMEOUT_MS;
      limit(newLimit);
      return this;
    }

    public Builder producerId(long value) {
      if (lastFieldSet < INDEX_TRANSACTION_TIMEOUT_MS) {
        transactionTimeoutMs(DEFAULT_TRANSACTION_TIMEOUT_MS);
      }
      assert lastFieldSet == INDEX_PRODUCER_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_ID;
      limit(newLimit);
      return this;
    }

    public Builder producerEpoch(short value) {
      assert lastFieldSet == INDEX_PRODUCER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_PRODUCER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PRODUCER_EPOCH;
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
    public Builder set(InitProducerIdRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public InitProducerIdRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
