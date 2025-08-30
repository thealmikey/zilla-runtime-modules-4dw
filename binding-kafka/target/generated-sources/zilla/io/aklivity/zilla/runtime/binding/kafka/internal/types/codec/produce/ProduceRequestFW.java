// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.produce;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProduceRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_TRANSACTIONAL_ID = 0;

  public static final int FIELD_OFFSET_ACKS = 0;

  private static final int FIELD_SIZE_ACKS = 2;

  public static final int FIELD_OFFSET_TIMEOUT = FIELD_OFFSET_ACKS + FIELD_SIZE_ACKS;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_TOPIC_COUNT = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  private static final int FIELD_SIZE_TOPIC_COUNT = 4;

  private final String16FW transactionalIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW transactionalId() {
    return transactionalIdRO;
  }

  public short acks() {
    return buffer().getShort(transactionalIdRO.limit() + FIELD_OFFSET_ACKS, ByteOrder.BIG_ENDIAN);
  }

  public int timeout() {
    return buffer().getInt(transactionalIdRO.limit() + FIELD_OFFSET_TIMEOUT, ByteOrder.BIG_ENDIAN);
  }

  public int topicCount() {
    return buffer().getInt(transactionalIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ProduceRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    transactionalIdRO.wrap(buffer, offset + FIELD_OFFSET_TRANSACTIONAL_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProduceRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == transactionalIdRO.tryWrap(buffer, offset + FIELD_OFFSET_TRANSACTIONAL_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return transactionalIdRO.limit() + FIELD_OFFSET_TOPIC_COUNT + FIELD_SIZE_TOPIC_COUNT;
  }

  @Override
  public String toString() {
    return String.format("PRODUCE_REQUEST [transactionalId=%s, acks=%d, timeout=%d, topicCount=%d]", transactionalIdRO.asString(), acks(), timeout(), topicCount());
  }

  public static final class Builder extends Flyweight.Builder<ProduceRequestFW> {
    private static final int INDEX_TRANSACTIONAL_ID = 0;

    private static final int INDEX_ACKS = 1;

    private static final int INDEX_TIMEOUT = 2;

    private static final int INDEX_TOPIC_COUNT = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder transactionalIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProduceRequestFW());
    }

    private String16FW.Builder transactionalId() {
      assert lastFieldSet == INDEX_TRANSACTIONAL_ID - 1;
      return transactionalIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder transactionalId(String value) {
      String16FW.Builder transactionalIdRW = transactionalId();
      transactionalIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TRANSACTIONAL_ID;
      limit(transactionalIdRW.build().limit());
      return this;
    }

    public Builder transactionalId(String16FW value) {
      String16FW.Builder transactionalIdRW = transactionalId();
      transactionalIdRW.set(value);
      lastFieldSet = INDEX_TRANSACTIONAL_ID;
      limit(transactionalIdRW.build().limit());
      return this;
    }

    public Builder transactionalId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder transactionalIdRW = transactionalId();
      transactionalIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TRANSACTIONAL_ID;
      limit(transactionalIdRW.build().limit());
      return this;
    }

    public Builder acks(short value) {
      assert lastFieldSet == INDEX_ACKS - 1;
      int newLimit = limit() + FIELD_SIZE_ACKS;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ACKS;
      limit(newLimit);
      return this;
    }

    public Builder timeout(int value) {
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TIMEOUT;
      limit(newLimit);
      return this;
    }

    public Builder topicCount(int value) {
      assert lastFieldSet == INDEX_TOPIC_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_TOPIC_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_TOPIC_COUNT;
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
    public Builder set(ProduceRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProduceRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
