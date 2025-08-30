// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AssignmentFW extends Flyweight {
  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 4;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final String16FW memberIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private OctetsFW valueRO = new OctetsFW();

  public String16FW memberId() {
    return memberIdRO;
  }

  public int length() {
    return buffer().getInt(memberIdRO.limit() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN);
  }

  public OctetsFW value() {
    return length() == -1 ? null : valueRO;
  }

  @Override
  public AssignmentFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    memberIdRO.wrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit);
    valueRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_VALUE, memberIdRO.limit() + FIELD_OFFSET_VALUE + ((int) length() == -1 ? 0 : (int) length()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public AssignmentFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    int limit;
    limit = memberIdRO.limit() + FIELD_OFFSET_VALUE + ((int) length() == -1 ? 0 : (int) length()) ;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_VALUE, limit)) {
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
    return String.format("ASSIGNMENT [memberId=%s, length=%d, value=%s]", memberIdRO.asString(), length(), value());
  }

  public static final class Builder extends Flyweight.Builder<AssignmentFW> {
    private static final int INDEX_MEMBER_ID = 0;

    public static final int DEFAULT_LENGTH = 0;

    private static final int INDEX_VALUE = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder memberIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int dynamicOffsetLength;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new AssignmentFW());
    }

    private String16FW.Builder memberId() {
      assert lastFieldSet == INDEX_MEMBER_ID - 1;
      return memberIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder memberId(String value) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    public Builder memberId(String16FW value) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(value);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    public Builder memberId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    private Builder length(int value) {
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      length(DEFAULT_LENGTH);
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
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(AssignmentFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public AssignmentFW build() {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetLength);
        length(-1);
        limit(limit);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
