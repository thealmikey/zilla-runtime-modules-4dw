// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class JoinGroupRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_SESSION_TIMEOUT_MILLIS = 0;

  private static final int FIELD_SIZE_SESSION_TIMEOUT_MILLIS = 4;

  public static final int FIELD_OFFSET_REBALANCE_TIMEOUT_MILLIS = FIELD_OFFSET_SESSION_TIMEOUT_MILLIS + FIELD_SIZE_SESSION_TIMEOUT_MILLIS;

  private static final int FIELD_SIZE_REBALANCE_TIMEOUT_MILLIS = 4;

  public static final int FIELD_OFFSET_MEMBER_ID = FIELD_OFFSET_REBALANCE_TIMEOUT_MILLIS + FIELD_SIZE_REBALANCE_TIMEOUT_MILLIS;

  public static final int FIELD_OFFSET_GROUP_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_PROTOCOL_TYPE = 0;

  public static final int FIELD_OFFSET_PROTOCOL_COUNT = 0;

  private static final int FIELD_SIZE_PROTOCOL_COUNT = 4;

  private final String16FW groupIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW memberIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private String16FW groupInstanceIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW protocolTypeRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW groupId() {
    return groupIdRO;
  }

  public int sessionTimeoutMillis() {
    return buffer().getInt(groupIdRO.limit() + FIELD_OFFSET_SESSION_TIMEOUT_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public int rebalanceTimeoutMillis() {
    return buffer().getInt(groupIdRO.limit() + FIELD_OFFSET_REBALANCE_TIMEOUT_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public String16FW memberId() {
    return memberIdRO;
  }

  public String16FW groupInstanceId() {
    return groupInstanceIdRO;
  }

  public String16FW protocolType() {
    return protocolTypeRO;
  }

  public int protocolCount() {
    return buffer().getInt(protocolTypeRO.limit() + FIELD_OFFSET_PROTOCOL_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public JoinGroupRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    groupIdRO.wrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit);
    memberIdRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit);
    groupInstanceIdRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit);
    protocolTypeRO.wrap(buffer, groupInstanceIdRO.limit() + FIELD_OFFSET_PROTOCOL_TYPE, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public JoinGroupRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == groupInstanceIdRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (null == protocolTypeRO.tryWrap(buffer, groupInstanceIdRO.limit() + FIELD_OFFSET_PROTOCOL_TYPE, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return protocolTypeRO.limit() + FIELD_OFFSET_PROTOCOL_COUNT + FIELD_SIZE_PROTOCOL_COUNT;
  }

  @Override
  public String toString() {
    return String.format("JOIN_GROUP_REQUEST [groupId=%s, sessionTimeoutMillis=%d, rebalanceTimeoutMillis=%d, memberId=%s, groupInstanceId=%s, protocolType=%s, protocolCount=%d]", groupIdRO.asString(), sessionTimeoutMillis(), rebalanceTimeoutMillis(), memberIdRO.asString(), groupInstanceIdRO.asString(), protocolTypeRO.asString(), protocolCount());
  }

  public static final class Builder extends Flyweight.Builder<JoinGroupRequestFW> {
    private static final int INDEX_GROUP_ID = 0;

    private static final int INDEX_SESSION_TIMEOUT_MILLIS = 1;

    private static final int INDEX_REBALANCE_TIMEOUT_MILLIS = 2;

    private static final int INDEX_MEMBER_ID = 3;

    private static final int INDEX_GROUP_INSTANCE_ID = 4;

    public static final String DEFAULT_GROUP_INSTANCE_ID = null;

    private static final int INDEX_PROTOCOL_TYPE = 5;

    private static final int INDEX_PROTOCOL_COUNT = 6;

    private static final int FIELD_COUNT = 7;

    private final String16FW.Builder groupIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder memberIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder groupInstanceIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder protocolTypeRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new JoinGroupRequestFW());
    }

    private String16FW.Builder groupId() {
      assert lastFieldSet == INDEX_GROUP_ID - 1;
      return groupIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupId(String value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(String16FW value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder sessionTimeoutMillis(int value) {
      assert lastFieldSet == INDEX_SESSION_TIMEOUT_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_SESSION_TIMEOUT_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_SESSION_TIMEOUT_MILLIS;
      limit(newLimit);
      return this;
    }

    public Builder rebalanceTimeoutMillis(int value) {
      assert lastFieldSet == INDEX_REBALANCE_TIMEOUT_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_REBALANCE_TIMEOUT_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_REBALANCE_TIMEOUT_MILLIS;
      limit(newLimit);
      return this;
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

    private String16FW.Builder protocolType() {
      if (lastFieldSet < INDEX_GROUP_INSTANCE_ID) {
        groupInstanceId((String) null);
      }
      assert lastFieldSet == INDEX_PROTOCOL_TYPE - 1;
      return protocolTypeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder protocolType(String value) {
      String16FW.Builder protocolTypeRW = protocolType();
      protocolTypeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PROTOCOL_TYPE;
      limit(protocolTypeRW.build().limit());
      return this;
    }

    public Builder protocolType(String16FW value) {
      String16FW.Builder protocolTypeRW = protocolType();
      protocolTypeRW.set(value);
      lastFieldSet = INDEX_PROTOCOL_TYPE;
      limit(protocolTypeRW.build().limit());
      return this;
    }

    public Builder protocolType(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder protocolTypeRW = protocolType();
      protocolTypeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PROTOCOL_TYPE;
      limit(protocolTypeRW.build().limit());
      return this;
    }

    public Builder protocolCount(int value) {
      assert lastFieldSet == INDEX_PROTOCOL_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_PROTOCOL_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PROTOCOL_COUNT;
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
    public Builder set(JoinGroupRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public JoinGroupRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
