// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaOffsetCommitBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_HOST = 0;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  private final String16FW groupIdRO = new String16FW();

  private final String16FW memberIdRO = new String16FW();

  private final String16FW instanceIdRO = new String16FW();

  private final String16FW hostRO = new String16FW();

  public String16FW groupId() {
    return groupIdRO;
  }

  public String16FW memberId() {
    return memberIdRO;
  }

  public String16FW instanceId() {
    return instanceIdRO;
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT);
  }

  @Override
  public KafkaOffsetCommitBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    groupIdRO.wrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit);
    memberIdRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit);
    instanceIdRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_INSTANCE_ID, maxLimit);
    hostRO.wrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_HOST, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaOffsetCommitBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == instanceIdRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return hostRO.limit() + FIELD_OFFSET_PORT + FIELD_SIZE_PORT;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_OFFSET_COMMIT_BEGIN_EX [groupId=%s, memberId=%s, instanceId=%s, host=%s, port=%d]", groupIdRO.asString(), memberIdRO.asString(), instanceIdRO.asString(), hostRO.asString(), port());
  }

  public static final class Builder extends Flyweight.Builder<KafkaOffsetCommitBeginExFW> {
    private static final int INDEX_GROUP_ID = 0;

    private static final int INDEX_MEMBER_ID = 1;

    private static final int INDEX_INSTANCE_ID = 2;

    private static final int INDEX_HOST = 3;

    private static final int INDEX_PORT = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder groupIdRW = new String16FW.Builder();

    private final String16FW.Builder memberIdRW = new String16FW.Builder();

    private final String16FW.Builder instanceIdRW = new String16FW.Builder();

    private final String16FW.Builder hostRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaOffsetCommitBeginExFW());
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

    private String16FW.Builder instanceId() {
      assert lastFieldSet == INDEX_INSTANCE_ID - 1;
      return instanceIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder instanceId(String value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(String16FW value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    private String16FW.Builder host() {
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(String16FW value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PORT;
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
    public Builder set(KafkaOffsetCommitBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaOffsetCommitBeginExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
