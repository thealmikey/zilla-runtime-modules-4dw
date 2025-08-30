// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.consumer;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ConsumerSubscriptionUserdataFW extends Flyweight {
  public static final int FIELD_OFFSET_USERDATA_LENGTH = 0;

  private static final int FIELD_SIZE_USERDATA_LENGTH = 4;

  public static final int FIELD_OFFSET_USERDATA = FIELD_OFFSET_USERDATA_LENGTH + FIELD_SIZE_USERDATA_LENGTH;

  public static final int FIELD_OFFSET_OWNED_PARTITIONS = 0;

  private static final int FIELD_SIZE_OWNED_PARTITIONS = 4;

  private final OctetsFW userdataRO = new OctetsFW();

  public long userdataLength() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_USERDATA_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  public OctetsFW userdata() {
    return userdataRO;
  }

  public int ownedPartitions() {
    return buffer().getInt(userdataRO.limit() + FIELD_OFFSET_OWNED_PARTITIONS, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public ConsumerSubscriptionUserdataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    userdataRO.wrap(buffer, offset + FIELD_OFFSET_USERDATA, offset + FIELD_OFFSET_USERDATA + (int) userdataLength());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ConsumerSubscriptionUserdataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_USERDATA + (int) userdataLength();
    if (limit > maxLimit || null == userdataRO.tryWrap(buffer, offset + FIELD_OFFSET_USERDATA, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return userdataRO.limit() + FIELD_OFFSET_OWNED_PARTITIONS + FIELD_SIZE_OWNED_PARTITIONS;
  }

  @Override
  public String toString() {
    return String.format("CONSUMER_SUBSCRIPTION_USERDATA [userdataLength=%d, userdata=%s, ownedPartitions=%d]", userdataLength(), userdata(), ownedPartitions());
  }

  public static final class Builder extends Flyweight.Builder<ConsumerSubscriptionUserdataFW> {
    public static final long DEFAULT_USERDATA_LENGTH = 0;

    private static final int INDEX_USERDATA = 0;

    private static final int INDEX_OWNED_PARTITIONS = 1;

    private static final int FIELD_COUNT = 2;

    private int dynamicOffsetUserdataLength;

    private final OctetsFW.Builder userdataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ConsumerSubscriptionUserdataFW());
    }

    private Builder userdataLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"userdataLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"userdataLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_USERDATA_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      dynamicOffsetUserdataLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder userdata() {
      userdataLength(DEFAULT_USERDATA_LENGTH);
      assert lastFieldSet == INDEX_USERDATA - 1;
      return userdataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder userdata(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder userdataRW = userdata();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"userdata\" that does not default to null");
      }
      userdataRW.set(value);
      newLimit = userdataRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder userdataRW = userdata();
      mutator.accept(userdataRW);
      int newLimit = userdataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder userdata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder userdataRW = userdata();
      userdataRW.set(buffer, offset, length);
      int newLimit = userdataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetUserdataLength);
      userdataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_USERDATA;
      return this;
    }

    public Builder ownedPartitions(int value) {
      assert lastFieldSet == INDEX_OWNED_PARTITIONS - 1;
      int newLimit = limit() + FIELD_SIZE_OWNED_PARTITIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_OWNED_PARTITIONS;
      limit(newLimit);
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetUserdataLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetUserdataLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(ConsumerSubscriptionUserdataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ConsumerSubscriptionUserdataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
