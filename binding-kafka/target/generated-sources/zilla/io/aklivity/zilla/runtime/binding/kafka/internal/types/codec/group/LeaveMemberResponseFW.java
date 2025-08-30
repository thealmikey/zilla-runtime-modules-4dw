// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class LeaveMemberResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_GROUP_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_ERROR_CODE = 0;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  private final String16FW memberIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private String16FW groupInstanceIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW memberId() {
    return memberIdRO;
  }

  public String16FW groupInstanceId() {
    return groupInstanceIdRO;
  }

  public short errorCode() {
    return buffer().getShort(groupInstanceIdRO.limit() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public LeaveMemberResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    memberIdRO.wrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit);
    groupInstanceIdRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public LeaveMemberResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == groupInstanceIdRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return groupInstanceIdRO.limit() + FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;
  }

  @Override
  public String toString() {
    return String.format("LEAVE_MEMBER_RESPONSE [memberId=%s, groupInstanceId=%s, errorCode=%d]", memberIdRO.asString(), groupInstanceIdRO.asString(), errorCode());
  }

  public static final class Builder extends Flyweight.Builder<LeaveMemberResponseFW> {
    private static final int INDEX_MEMBER_ID = 0;

    private static final int INDEX_GROUP_INSTANCE_ID = 1;

    public static final String DEFAULT_GROUP_INSTANCE_ID = null;

    private static final int INDEX_ERROR_CODE = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder memberIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder groupInstanceIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new LeaveMemberResponseFW());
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

    private String16FW.Builder groupInstanceId() {
      assert lastFieldSet == INDEX_GROUP_INSTANCE_ID - 1;
      return groupInstanceIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupInstanceId(String value) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    public Builder groupInstanceId(String16FW value) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(value);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    public Builder groupInstanceId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    public Builder errorCode(short value) {
      if (lastFieldSet < INDEX_GROUP_INSTANCE_ID) {
        groupInstanceId((String) null);
      }
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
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
    public Builder set(LeaveMemberResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public LeaveMemberResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
