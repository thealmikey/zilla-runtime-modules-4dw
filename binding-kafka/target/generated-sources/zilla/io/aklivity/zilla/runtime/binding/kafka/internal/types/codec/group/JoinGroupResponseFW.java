// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class JoinGroupResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_GENERATED_ID = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_GENERATED_ID = 4;

  public static final int FIELD_OFFSET_PROTOCOL_NAME = FIELD_OFFSET_GENERATED_ID + FIELD_SIZE_GENERATED_ID;

  public static final int FIELD_OFFSET_LEADER = 0;

  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_MEMBER_COUNT = 0;

  private static final int FIELD_SIZE_MEMBER_COUNT = 4;

  private final String16FW protocolNameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW leaderRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final String16FW memberIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public int generatedId() {
    return buffer().getInt(offset() + FIELD_OFFSET_GENERATED_ID, ByteOrder.BIG_ENDIAN);
  }

  public String16FW protocolName() {
    return protocolNameRO;
  }

  public String16FW leader() {
    return leaderRO;
  }

  public String16FW memberId() {
    return memberIdRO;
  }

  public int memberCount() {
    return buffer().getInt(memberIdRO.limit() + FIELD_OFFSET_MEMBER_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public JoinGroupResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    protocolNameRO.wrap(buffer, offset + FIELD_OFFSET_PROTOCOL_NAME, maxLimit);
    leaderRO.wrap(buffer, protocolNameRO.limit() + FIELD_OFFSET_LEADER, maxLimit);
    memberIdRO.wrap(buffer, leaderRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public JoinGroupResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == protocolNameRO.tryWrap(buffer, offset + FIELD_OFFSET_PROTOCOL_NAME, maxLimit)) {
      return null;
    }
    if (null == leaderRO.tryWrap(buffer, protocolNameRO.limit() + FIELD_OFFSET_LEADER, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, leaderRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return memberIdRO.limit() + FIELD_OFFSET_MEMBER_COUNT + FIELD_SIZE_MEMBER_COUNT;
  }

  @Override
  public String toString() {
    return String.format("JOIN_GROUP_RESPONSE [correlationId=%d, throttleTimeMillis=%d, errorCode=%d, generatedId=%d, protocolName=%s, leader=%s, memberId=%s, memberCount=%d]", correlationId(), throttleTimeMillis(), errorCode(), generatedId(), protocolNameRO.asString(), leaderRO.asString(), memberIdRO.asString(), memberCount());
  }

  public static final class Builder extends Flyweight.Builder<JoinGroupResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_THROTTLE_TIME_MILLIS = 1;

    private static final int INDEX_ERROR_CODE = 2;

    private static final int INDEX_GENERATED_ID = 3;

    private static final int INDEX_PROTOCOL_NAME = 4;

    private static final int INDEX_LEADER = 5;

    private static final int INDEX_MEMBER_ID = 6;

    private static final int INDEX_MEMBER_COUNT = 7;

    private static final int FIELD_COUNT = 8;

    private final String16FW.Builder protocolNameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder leaderRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder memberIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new JoinGroupResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder throttleTimeMillis(int value) {
      assert lastFieldSet == INDEX_THROTTLE_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE_TIME_MILLIS;
      limit(newLimit);
      return this;
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
    }

    public Builder generatedId(int value) {
      assert lastFieldSet == INDEX_GENERATED_ID - 1;
      int newLimit = limit() + FIELD_SIZE_GENERATED_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_GENERATED_ID;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder protocolName() {
      assert lastFieldSet == INDEX_PROTOCOL_NAME - 1;
      return protocolNameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder protocolName(String value) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    public Builder protocolName(String16FW value) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(value);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    public Builder protocolName(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder protocolNameRW = protocolName();
      protocolNameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PROTOCOL_NAME;
      limit(protocolNameRW.build().limit());
      return this;
    }

    private String16FW.Builder leader() {
      assert lastFieldSet == INDEX_LEADER - 1;
      return leaderRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder leader(String value) {
      String16FW.Builder leaderRW = leader();
      leaderRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_LEADER;
      limit(leaderRW.build().limit());
      return this;
    }

    public Builder leader(String16FW value) {
      String16FW.Builder leaderRW = leader();
      leaderRW.set(value);
      lastFieldSet = INDEX_LEADER;
      limit(leaderRW.build().limit());
      return this;
    }

    public Builder leader(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder leaderRW = leader();
      leaderRW.set(buffer, offset, length);
      lastFieldSet = INDEX_LEADER;
      limit(leaderRW.build().limit());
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

    public Builder memberCount(int value) {
      assert lastFieldSet == INDEX_MEMBER_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_MEMBER_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_MEMBER_COUNT;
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
    public Builder set(JoinGroupResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public JoinGroupResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
